"""Leitura automática de notas fiscais de compra (PDF ou imagem) para o wizard de estoque.

Reaproveita de forma incremental os componentes de pré-processamento de imagem,
extração local de PDF e resolução de provedor de IA de ``app.services.soil_import``,
sem alterar o funcionamento da importação de análises de solo.
"""
from __future__ import annotations

import base64
import json
import logging
import re
import time
import unicodedata
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, Field

from app.core.config import Settings
from app.services import ai_models
from app.services.soil_import.ai_client import _estimate_cost, _explain_error, resolve_ai_config
from app.services.soil_import.pdf_extractor import (
    ExtractedPage,
    MAX_TEXT_CHARS,
    _extract_with_pyhanko,
    _try_pdfplumber,
    _try_pypdf,
    prepare_image_for_vision,
)

logger = logging.getLogger(__name__)

MAX_PURCHASE_FILE_BYTES = 12 * 1024 * 1024  # 12 MB
ALLOWED_IMAGE_TYPES = {"image/jpeg", "image/jpg", "image/png", "image/webp"}
ALLOWED_PDF_TYPES = {"application/pdf"}

_PURCHASE_KEYWORDS = (
    "danfe", "nf-e", "nfe", "nota fiscal", "cnpj", "emitente", "destinatario", "destinatário",
    "fornecedor", "quantidade", "qtd", "qtde", "valor unit", "v. unit", "valor total", "v. total",
    "cfop", "ncm", "icms", "fatura", "duplicata", "boleto", "vencimento", "cupom", "recibo",
    "produto", "descricao", "descrição", "mercadoria", "insumo", "adubo", "fertilizante",
    "diesel", "combustivel", "combustível", "defensivo", "semente", "total da nota",
)
_NUMBER_RE = re.compile(r"\b\d+(?:[.,]\d+)?\b")

_UNIT_MAP: dict[str, str] = {
    "kg": "kg", "kgs": "kg", "kilo": "kg", "quilo": "kg", "quilograma": "kg",
    "g": "g", "gr": "g", "grama": "g",
    "t": "t", "ton": "t", "tonelada": "t",
    "l": "L", "lt": "L", "lts": "L", "litro": "L", "litros": "L",
    "ml": "mL", "mililitro": "mL",
    "un": "un", "und": "un", "unid": "un", "unidade": "un", "pc": "un", "pç": "un", "peca": "un", "peça": "un",
    "par": "par", "pares": "par",
    "cx": "cx", "caixa": "cx",
    "sc": "sc", "saca": "sc", "saco": "sc", "sacos": "sc",
    "pct": "pct", "pacote": "pct",
    "gl": "L", "galao": "L", "galão": "L",
    "bd": "kg", "balde": "kg",
    "m": "m", "mt": "m", "metro": "m",
    "rl": "rl", "rolo": "rl",
}

_PAYMENT_METHOD_MAP: dict[str, str] = {
    "pix": "PIX",
    "boleto": "Boleto",
    "duplicata": "Boleto",
    "dinheiro": "Dinheiro",
    "transferencia": "Transferência",
    "transferência": "Transferência",
    "ted": "Transferência",
    "doc": "Transferência",
    "cartao": "Cartão de crédito",
    "cartão": "Cartão de crédito",
    "credito": "Cartão de crédito",
    "crédito": "Cartão de crédito",
    "cheque": "Cheque",
}


# ------------------------------------------------------------------ Schema de extração

class ExtractedPurchaseItem(BaseModel):
    name: str = Field(..., description="Nome claro do produto, insumo, combustível ou suprimento.")
    item_type_hint: Literal["insumo_agricola", "combustivel", "suprimento"] | None = Field(
        default=None,
        description="Classificação sugerida: insumo_agricola (adubo, defensivo, corretivo, foliar, semente), combustivel (diesel, gasolina, óleo, lubrificante) ou suprimento (EPI, ferramenta, peça, embalagem, material geral).",
    )
    packs: float | None = Field(
        default=None,
        description="Quantidade de embalagens/unidades compradas (ex.: 20 sacos -> 20; 1500 L a granel -> 1500).",
    )
    size_per_pack: float | None = Field(
        default=None,
        description="Conteúdo de cada embalagem na unidade informada (ex.: saco de 50 kg -> 50; item vendido por litro ou unidade direta -> 1).",
    )
    unit: str | None = Field(
        default=None,
        description="Unidade de medida do conteúdo (ex.: kg, L, un, mL, g, t, par, cx, m).",
    )
    price_per_pack: float | None = Field(
        default=None,
        description="Preço unitário por embalagem em reais (ex.: 180.50).",
    )
    total_price: float | None = Field(
        default=None,
        description="Valor total desta linha de item na nota em reais.",
    )
    batch: str | None = Field(default=None, description="Número de lote se informado na nota.")
    manufacture_date: str | None = Field(default=None, description="Data de fabricação YYYY-MM-DD se constar.")
    expiration_date: str | None = Field(default=None, description="Data de validade YYYY-MM-DD se constar.")


class ExtractedPurchasePayment(BaseModel):
    mode: Literal["vista", "prazo", "cartao"] | None = Field(
        default=None,
        description="vista (à vista/PIX/dinheiro/transferência), prazo (boleto/duplicata parcelada ou vencimento futuro), cartao (cartão de crédito).",
    )
    method: str | None = Field(default=None, description="Meio de pagamento: PIX, Boleto, Transferência, Dinheiro, Cartão de crédito.")
    installments_count: int | None = Field(default=None, description="Quantidade de parcelas se parcelado (1 a 24).")
    first_due_date: str | None = Field(default=None, description="Data do primeiro vencimento YYYY-MM-DD se constar na fatura/duplicatas.")


class ExtractedPurchaseNote(BaseModel):
    is_purchase_document: bool = Field(
        ...,
        description="True se o documento for nota fiscal (DANFE/NF-e/NFC-e), cupom, pedido, orçamento ou recibo de compra; False caso contrário.",
    )
    overall_confidence: Literal["high", "medium", "low"] = Field(default="medium")
    supplier: str | None = Field(default=None, description="Nome fantasia ou razão social do fornecedor/emitente.")
    invoice_number: str | None = Field(default=None, description="Número da nota fiscal, cupom ou pedido.")
    purchase_date: str | None = Field(default=None, description="Data de emissão ou compra no formato YYYY-MM-DD.")
    notes: str | None = Field(default=None, description="Observação breve relevante da nota, se houver.")
    freight_total: float | None = Field(
        default=None,
        description="Frete, seguro, outras despesas e impostos somados ao total da nota, menos descontos (R$). Vazio se não houver.",
    )
    payment: ExtractedPurchasePayment | None = None
    items: list[ExtractedPurchaseItem] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


SYSTEM_PURCHASE_PROMPT = """Você é um especialista em leitura de notas fiscais agrícolas brasileiras (DANFE, NF-e, NFC-e, cupons, recibos e pedidos de compra de fazendas).

Extraia com máxima precisão os dados estruturados da compra:
1. Fornecedor (emitente — prefira o nome mais legível, sem CNPJ no campo nome), número da nota e data de emissão (YYYY-MM-DD).
2. Todos os itens/produtos comprados:
   - Nome limpo e útil para estoque (remova códigos internos longos na frente do nome).
   - Classifique `item_type_hint`:
     * `insumo_agricola`: adubos, fertilizantes, NPK, ureia, calcário, gesso, fungicidas, herbicidas, inseticidas, adjuvantes, foliares, sementes, mudas.
     * `combustivel`: diesel, S10, S500, gasolina, etanol, arla, óleo lubrificante, graxa.
     * `suprimento`: EPIs (luva, bota, máscara), ferramentas, peças de máquina, sacaria, lona, material elétrico/hidráulico, suprimentos gerais.
   - Para embalagens e quantidades:
     * Se a descrição indicar embalagem (ex.: "UREIA SC 50KG" com Qtd 20 e V.Unit 180,00): `packs=20`, `size_per_pack=50`, `unit="kg"`, `price_per_pack=180.0`, `total_price=3600.0`.
     * Se for galão/bombona (ex.: "FUNGICIDA GL 5L" com Qtd 4 e V.Unit 250,00): `packs=4`, `size_per_pack=5`, `unit="L"`, `price_per_pack=250.0`, `total_price=1000.0`.
     * Se for granel ou unidade direta (ex.: "DIESEL S10" Qtd 1500 L a 6,10): `packs=1500`, `size_per_pack=1`, `unit="L"`, `price_per_pack=6.10`, `total_price=9150.0`.
   - Preserve sempre `total_price` da linha quando visível para conferência.
   - Extraia `batch` (lote), `manufacture_date` e `expiration_date` se estiverem explícitos na nota.
3. Pagamento: se houver quadro de Fatura/Duplicatas com vencimentos futuros, marque `mode="prazo"`, `installments_count` e `first_due_date` (YYYY-MM-DD). Se indicar PIX/Dinheiro/À vista, `mode="vista"`. Se indicar Cartão de crédito, `mode="cartao"`.
4. Não invente dados ausentes: deixe `null` quando não constar no documento e adicione um aviso curto em `warnings` se algum trecho estiver ilegível ou cortado.
5. Se o documento NÃO for uma nota, cupom, recibo ou pedido de compra, retorne `is_purchase_document=false` com `items=[]`.
"""


@dataclass
class PurchaseExtractionResult:
    extracted: ExtractedPurchaseNote
    provider: str
    model: str
    extraction_mode: str
    escalated: bool = False
    prompt_tokens: int = 0
    completion_tokens: int = 0
    estimated_cost_usd: float = 0.0
    duration_ms: float = 0.0
    pre_warnings: list[str] = field(default_factory=list)


# ------------------------------------------------------------------ Extração local de PDF para notas

def _evaluate_purchase_pdf_quality(pages: list[ExtractedPage]) -> tuple[bool, str]:
    full = "\n\n".join(p.text for p in pages if p.text).strip()
    if not full:
        return False, "PDF sem camada de texto legível."
    printable = sum(1 for ch in full if ch.isprintable() or ch in "\n\r\t")
    printable_ratio = printable / max(1, len(full))
    garbled = full.count("\ufffd") + sum(1 for ch in full if ord(ch) < 32 and ch not in "\n\r\t")
    garbled_ratio = garbled / max(1, len(full))
    lower = full.casefold()
    kw_hits = sum(1 for kw in _PURCHASE_KEYWORDS if kw in lower)
    num_hits = len(_NUMBER_RE.findall(full))
    has_scanned = any(p.has_images and len((p.text or "").strip()) < 60 for p in pages)
    sufficient = (
        len(full) >= 80
        and printable_ratio >= 0.92
        and garbled_ratio < 0.04
        and kw_hits >= 2
        and num_hits >= 3
        and not has_scanned
    )
    return sufficient, full[:MAX_TEXT_CHARS]


def extract_purchase_pdf_text(raw_bytes: bytes) -> tuple[bool, str]:
    """Extrai texto local de PDF usando os extratores do motor de solo (pdfplumber → pypdf → pyHanko)."""
    if not raw_bytes or not raw_bytes.lstrip().startswith(b"%PDF"):
        raise ValueError("O arquivo enviado não parece ser um PDF válido.")

    pages: list[ExtractedPage] | None = None
    for name, fn in (("pdfplumber", _try_pdfplumber), ("pypdf", _try_pypdf)):
        try:
            res = fn(raw_bytes)
        except ValueError:
            raise
        except Exception as exc:
            logger.debug("Extrator %s falhou na nota de compra: %s", name, exc)
            res = None
        if res is not None:
            pages, _total = res
            break

    if pages is None:
        pages, _total = _extract_with_pyhanko(raw_bytes)

    return _evaluate_purchase_pdf_quality(pages)


# ------------------------------------------------------------------ Chamada à IA (OpenAI / Anthropic)

def _user_instruction(*, filename: str, mode: str, text_content: str | None = None) -> str:
    header = (
        f"Arquivo enviado: {filename}\n"
        "Extraia fornecedor, número da nota, data, todos os itens comprados (quantidades, unidades e valores) "
        "e dados de pagamento desta nota de compra."
    )
    if mode == "local_text" and text_content:
        return f"{header}\n\nTEXTO EXTRAÍDO DO PDF:\n{text_content}"
    return f"{header}\n\nAnalise visualmente a nota fiscal/imagem anexada com atenção às quantidades, unidades e valores."


def _call_openai(
    *,
    api_key: str,
    model: str,
    filename: str,
    mode: str,
    text_content: str | None = None,
    image_media_type: str | None = None,
    image_b64: str | None = None,
    pdf_bytes: bytes | None = None,
    timeout: float = 55.0,
) -> tuple[ExtractedPurchaseNote, int, int]:
    from openai import OpenAI

    client = OpenAI(api_key=api_key, timeout=timeout, max_retries=0)
    instruction = _user_instruction(filename=filename, mode=mode, text_content=text_content)

    user_content: Any
    if mode == "local_text":
        user_content = instruction
    else:
        parts: list[dict[str, Any]] = []
        if image_b64 and image_media_type:
            parts.append({
                "type": "image_url",
                "image_url": {"url": f"data:{image_media_type};base64,{image_b64}", "detail": "high"},
            })
        elif pdf_bytes:
            b64_pdf = base64.b64encode(pdf_bytes).decode("ascii")
            parts.append({
                "type": "file",
                "file": {
                    "filename": filename or "nota.pdf",
                    "file_data": f"data:application/pdf;base64,{b64_pdf}",
                },
            })
        parts.append({"type": "text", "text": instruction})
        user_content = parts

    kwargs: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM_PURCHASE_PROMPT},
            {"role": "user", "content": user_content},
        ],
        "response_format": ExtractedPurchaseNote,
        "max_completion_tokens": 3500,
    }
    kwargs.update(ai_models.openai_sampling(model, tools=False, temperature=0.0))

    response = client.beta.chat.completions.parse(**kwargs)
    parsed = response.choices[0].message.parsed
    if parsed is None:
        raw_text = response.choices[0].message.content or "{}"
        parsed = ExtractedPurchaseNote.model_validate_json(raw_text)

    usage = getattr(response, "usage", None)
    pt = int(getattr(usage, "prompt_tokens", 0) or 0)
    ct = int(getattr(usage, "completion_tokens", 0) or 0)
    return parsed, pt, ct


def _call_anthropic(
    *,
    api_key: str,
    model: str,
    filename: str,
    mode: str,
    text_content: str | None = None,
    image_media_type: str | None = None,
    image_b64: str | None = None,
    pdf_bytes: bytes | None = None,
    timeout: float = 65.0,
) -> tuple[ExtractedPurchaseNote, int, int]:
    import anthropic

    client = anthropic.Anthropic(api_key=api_key, timeout=timeout, max_retries=0)
    instruction = _user_instruction(filename=filename, mode=mode, text_content=text_content)

    blocks: list[dict[str, Any]] = []
    if mode != "local_text":
        if image_b64 and image_media_type:
            blocks.append({
                "type": "image",
                "source": {"type": "base64", "media_type": image_media_type, "data": image_b64},
            })
        elif pdf_bytes:
            b64_pdf = base64.b64encode(pdf_bytes).decode("ascii")
            blocks.append({
                "type": "document",
                "source": {"type": "base64", "media_type": "application/pdf", "data": b64_pdf},
            })
    blocks.append({"type": "text", "text": instruction})

    tool_schema = ExtractedPurchaseNote.model_json_schema()
    params: dict[str, Any] = {
        "model": model,
        "max_tokens": 3500,
        "system": SYSTEM_PURCHASE_PROMPT + "\n\nResponda sempre chamando a ferramenta registrar_leitura_nota_compra.",
        "messages": [{"role": "user", "content": blocks}],
        "tools": [{
            "name": "registrar_leitura_nota_compra",
            "description": "Registra a leitura estruturada dos dados e itens da nota de compra.",
            "input_schema": tool_schema,
        }],
        "tool_choice": ai_models.anthropic_tool_choice(model, "registrar_leitura_nota_compra"),
    }
    if model.startswith(("claude-opus-5", "claude-fable-5", "claude-sonnet-5-5")):
        params.update(betas=["server-side-fallback-2026-07-01"], fallbacks="default")
        response = client.beta.messages.create(**params)
    else:
        response = client.messages.create(**params)

    payload: dict[str, Any] | None = None
    for block in response.content:
        if getattr(block, "type", None) == "tool_use" and getattr(block, "name", "") == "registrar_leitura_nota_compra":
            payload = block.input
            break
    if payload is None:
        text_parts = [b.text for b in response.content if getattr(b, "type", None) == "text"]
        payload = json.loads("\n".join(text_parts) or "{}")

    parsed = ExtractedPurchaseNote.model_validate(payload)
    usage = getattr(response, "usage", None)
    pt = int(getattr(usage, "input_tokens", 0) or 0)
    ct = int(getattr(usage, "output_tokens", 0) or 0)
    return parsed, pt, ct


def _needs_escalation(note: ExtractedPurchaseNote) -> bool:
    if not note.is_purchase_document:
        return False
    if note.overall_confidence == "low":
        return True
    if not note.items:
        return True
    return False


def purchase_document_is_pdf(filename: str, content_type: str, raw_bytes: bytes) -> bool:
    if not raw_bytes:
        raise ValueError("Selecione um arquivo PDF ou imagem da nota para fazer a leitura.")
    if len(raw_bytes) > MAX_PURCHASE_FILE_BYTES:
        raise ValueError("O arquivo é muito grande (máximo de 12 MB). Envie um PDF menor ou uma foto mais leve.")

    ct = (content_type or "").split(";")[0].strip().lower()
    fname = (filename or "nota").strip()
    is_pdf = ct in ALLOWED_PDF_TYPES or fname.lower().endswith(".pdf") or raw_bytes.lstrip().startswith(b"%PDF")
    is_img = ct in ALLOWED_IMAGE_TYPES or fname.lower().endswith((".jpg", ".jpeg", ".png", ".webp"))
    if not is_pdf and not is_img:
        raise ValueError("Formato não suportado. Envie um PDF ou uma imagem (JPG, PNG ou WEBP) da nota.")
    return is_pdf


def interpret_purchase_document(
    *,
    filename: str,
    content_type: str,
    raw_bytes: bytes,
    settings: Settings | None = None,
    local_pdf_text: tuple[bool, str] | None = None,
) -> PurchaseExtractionResult:
    """Extrai os dados de uma nota de compra (PDF ou imagem) com fallback automático para modelo avançado."""
    is_pdf = purchase_document_is_pdf(filename, content_type, raw_bytes)
    ct = (content_type or "").split(";")[0].strip().lower()
    fname = (filename or "nota").strip()

    pre_warnings: list[str] = []
    mode = "multimodal_vision"
    text_content: str | None = None
    image_media_type: str | None = None
    image_b64: str | None = None
    pdf_bytes: bytes | None = None

    if is_pdf:
        pdf_bytes = raw_bytes
        sufficient, extracted_text = local_pdf_text if local_pdf_text is not None else extract_purchase_pdf_text(raw_bytes)
        if sufficient:
            mode = "local_text"
            text_content = extracted_text
    else:
        prepared = prepare_image_for_vision(raw_bytes, content_type=ct)
        image_media_type = prepared.media_type
        image_b64 = prepared.base64_data
        pre_warnings.extend(prepared.warnings)

    provider, api_key, fast_model, strong_model = resolve_ai_config(settings)
    caller = _call_openai if provider == "openai" else _call_anthropic

    started = time.perf_counter()
    total_pt = 0
    total_ct = 0
    total_cost = 0.0
    used_model = fast_model
    escalated = False

    def _invoke(target_model: str, target_mode: str) -> ExtractedPurchaseNote:
        nonlocal total_pt, total_ct, total_cost, used_model
        used_model = target_model
        parsed, pt, ct_tok = caller(
            api_key=api_key,
            model=target_model,
            filename=fname,
            mode=target_mode,
            text_content=text_content if target_mode == "local_text" else None,
            image_media_type=image_media_type,
            image_b64=image_b64,
            pdf_bytes=pdf_bytes,
        )
        total_pt += pt
        total_ct += ct_tok
        total_cost += _estimate_cost(target_model, pt, ct_tok)
        return parsed

    try:
        extracted = _invoke(fast_model, mode)
    except Exception as exc:
        logger.warning(
            "Leitura de nota de compra falhou no modelo econômico %s (%s)",
            fast_model, type(exc).__name__,
        )
        raise ValueError(_explain_error(provider, exc, fast_model)) from None

    if _needs_escalation(extracted) and strong_model and strong_model != fast_model:
        next_mode = "multimodal_vision" if (mode == "local_text" and pdf_bytes) else mode
        try:
            escalated = True
            extracted = _invoke(strong_model, next_mode)
            mode = next_mode
        except Exception as exc:
            logger.warning(
                "Leitura de nota de compra falhou no modelo avançado %s (%s)",
                strong_model, type(exc).__name__,
            )
            used_model = fast_model

    return PurchaseExtractionResult(
        extracted=extracted,
        provider=provider,
        model=used_model,
        extraction_mode=mode,
        escalated=escalated,
        prompt_tokens=total_pt,
        completion_tokens=total_ct,
        estimated_cost_usd=round(total_cost, 6),
        duration_ms=round((time.perf_counter() - started) * 1000.0, 1),
        pre_warnings=pre_warnings,
    )


# ------------------------------------------------------------------ Normalização para o wizard de compra

def _plain(value: str | None) -> str:
    raw = unicodedata.normalize("NFKD", (value or "").strip())
    return "".join(ch for ch in raw if not unicodedata.combining(ch)).lower().strip()


def _valid_iso_date(raw: str | None) -> str:
    text = (raw or "").strip()[:10]
    if not text:
        return ""
    try:
        date.fromisoformat(text)
        return text
    except ValueError:
        return ""


def _normalize_unit(raw: str | None, allowed_units: list[str] | None = None) -> str:
    key = _plain(raw).replace(".", "")
    mapped = _UNIT_MAP.get(key, (raw or "").strip())
    if allowed_units:
        for candidate in allowed_units:
            if candidate.lower() == mapped.lower():
                return candidate
        return allowed_units[0]
    return mapped


def _match_catalog_or_ref(name: str, catalog: list[dict], references: list[dict]) -> tuple[dict | None, dict | None]:
    target = _plain(name)
    if not target:
        return None, None
    for c in catalog:
        if _plain(c.get("name")) == target:
            return c, None
    for r in references:
        if _plain(r.get("name")) == target:
            return None, r
    # Match parcial seguro apenas se o termo do catálogo estiver contido no nome da nota (>= 5 chars)
    for c in catalog:
        cname = _plain(c.get("name"))
        if len(cname) >= 5 and cname in target:
            return c, None
    for r in references:
        rname = _plain(r.get("name"))
        if len(rname) >= 5 and rname in target:
            return None, r
    return None, None


def clean_read_invoice_number(raw: str | None) -> str:
    """Número lido automaticamente: só dígitos e separadores vira número sem zeros à esquerda.

    ``00.00.001231`` → ``1231``. Com letras (recibos, pedidos) fica como foi lido.
    O que a pessoa digita no formulário não passa por aqui.
    """
    text = " ".join((raw or "").split())
    if text and re.fullmatch(r"[0-9.\-/ ]+", text) and any(ch.isdigit() for ch in text):
        return re.sub(r"\D", "", text).lstrip("0")[:40] or "0"
    return text[:40]


def normalize_purchase_for_wizard(
    extracted: ExtractedPurchaseNote,
    *,
    wizard_data: dict,
    extra_warnings: list[str] | None = None,
) -> dict:
    """Converte a leitura da IA no formato exato de ``note``, ``items`` e ``payment`` do wizard."""
    if not extracted.is_purchase_document:
        raise ValueError(
            "Este arquivo não parece ser uma nota fiscal ou recibo de compra. "
            "Você pode manter o anexo ou preencher os dados manualmente."
        )

    catalog = wizard_data.get("catalog") or []
    references = wizard_data.get("references") or []
    types = wizard_data.get("types") or []
    methods = wizard_data.get("methods") or []

    def _type_info_for(item_type_hint: str | None) -> dict | None:
        if not item_type_hint:
            return None
        for t in types:
            if t.get("item_type") == item_type_hint:
                return t
        return None

    normalized_items: list[dict] = []
    for raw_item in extracted.items:
        clean_name = (raw_item.name or "").strip()[:160]
        if not clean_name:
            continue
        known, ref = _match_catalog_or_ref(clean_name, catalog, references)

        item_type = ""
        category = ""
        type_key = ""
        unit = ""
        if known:
            item_type = known.get("item_type") or ""
            category = known.get("category") or ""
            unit = known.get("unit") or ""
            clean_name = known.get("name") or clean_name
        elif ref:
            item_type = ref.get("item_type") or ""
            category = ref.get("category") or ""
            type_key = ref.get("type_key") or ""
            unit = ref.get("unit") or ""
            clean_name = ref.get("name") or clean_name
        else:
            tinfo = _type_info_for(raw_item.item_type_hint)
            if tinfo:
                type_key = tinfo.get("key") or ""
                item_type = tinfo.get("item_type") or ""
                categories = tinfo.get("categories") or []
                category = categories[0] if categories else ""
                allowed = (tinfo.get("units") or {}).get(category) or []
                unit = _normalize_unit(raw_item.unit, allowed)
            else:
                unit = _normalize_unit(raw_item.unit)

        packs_val = float(raw_item.packs) if raw_item.packs and raw_item.packs > 0 else None
        size_val = float(raw_item.size_per_pack) if raw_item.size_per_pack and raw_item.size_per_pack > 0 else 1.0
        price_val = float(raw_item.price_per_pack) if raw_item.price_per_pack is not None and raw_item.price_per_pack >= 0 else None
        total_val = float(raw_item.total_price) if raw_item.total_price is not None and raw_item.total_price >= 0 else None

        # Se a quantidade de embalagens vier fracionada (ex.: 12.5 L), converte para 1 embalagem de 12,5 L
        if packs_val is not None and abs(packs_val - round(packs_val)) > 1e-4:
            combined_size = round(packs_val * size_val, 2)
            packs_val = 1.0
            size_val = combined_size
            if total_val is not None:
                price_val = round(total_val, 2)
            elif price_val is not None:
                price_val = round(price_val * combined_size, 2)

        if packs_val is None and total_val is not None and price_val and price_val > 0:
            est_packs = round(total_val / price_val)
            if est_packs >= 1:
                packs_val = float(est_packs)

        if price_val is None and total_val is not None and packs_val and packs_val > 0:
            price_val = round(total_val / packs_val, 2)

        normalized_items.append(
            {
                "name": clean_name,
                "item_type": item_type,
                "category": category,
                "type_key": type_key,
                "unit": unit,
                "packs": int(round(packs_val)) if packs_val is not None else None,
                "size": round(size_val, 2) if size_val else None,
                "price": round(price_val, 2) if price_val is not None else None,
                "batch": (raw_item.batch or "").strip()[:120],
                "manufacture_date": _valid_iso_date(raw_item.manufacture_date),
                "expiration_date": _valid_iso_date(raw_item.expiration_date),
            }
        )

    payment_out: dict[str, Any] = {}
    if extracted.payment:
        p = extracted.payment
        if p.mode in {"vista", "prazo", "cartao"}:
            payment_out["mode"] = p.mode
        if p.method:
            mapped_method = _PAYMENT_METHOD_MAP.get(_plain(p.method), p.method.strip())
            if not methods or mapped_method in methods:
                payment_out["method"] = mapped_method
        if p.installments_count and 1 <= int(p.installments_count) <= 24:
            payment_out["count"] = int(p.installments_count)
        due_iso = _valid_iso_date(p.first_due_date)
        if due_iso:
            payment_out["first_due"] = due_iso

    warnings = list(extra_warnings or [])
    for w in extracted.warnings or []:
        text = (w or "").strip()
        if text and text not in warnings:
            warnings.append(text)

    note_out = {
        "supplier": (extracted.supplier or "").strip()[:160],
        "invoice": clean_read_invoice_number(extracted.invoice_number),
        "date": _valid_iso_date(extracted.purchase_date),
        "notes": (extracted.notes or "").strip()[:200],
        # Diferença entre o total da nota e a soma dos produtos (frete, seguro, impostos, descontos).
        "freight": round(float(extracted.freight_total), 2) if extracted.freight_total else 0.0,
    }

    return {
        "note": note_out,
        "items": normalized_items,
        "payment": payment_out,
        "confidence": extracted.overall_confidence,
        "warnings": warnings,
    }
