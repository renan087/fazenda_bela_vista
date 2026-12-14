"""Leitura automatizada de documentos oficiais do cliente (CNH, RG/CIN, Cartão CNPJ, comprovante de residência).

Arquitetura em 2 camadas (preservando privacidade, LGPD e baixo custo):
1. **PDF com texto nativo (local, R$ 0,00):** extrai texto via `document_reader.pdf_text` (pyhanko) e aplica
   regras determinísticas quando identifica Nome + CPF/CNPJ válidos.
2. **Fotos (JPG/PNG/WEBP) ou PDFs escaneados / layout complexo:** usa Claude Haiku Vision
   (`ai_models.ANTHROPIC_FAST_DEFAULT`, ~US$ 0,0015 por documento) em memória, sem gravar o arquivo em disco.

Todos os campos retornados passam por validação estrita (dígitos verificadores de CPF/CNPJ, data válida,
CEP 8 dígitos, UF brasileira válida). O sistema NUNCA salva automaticamente: apenas pré-preenche o formulário
para o técnico conferir e confirmar.
"""

from __future__ import annotations

import base64
import io
import logging
import os
import re
from datetime import date
from typing import Any, Callable

from PIL import Image, ImageOps

from app.core.config import Settings, get_settings
from app.services import ai_models

logger = logging.getLogger(__name__)

MAX_CLIENT_DOC_BYTES = 10 * 1024 * 1024  # 10 MB
MAX_IMAGE_SIDE_PX = 1400

_LOWER_PARTICLES = {"da", "das", "de", "do", "dos", "e"}
_UPPER_SUFFIXES = {"ltda", "s/a", "sa", "me", "epp", "eireli", "s.a.", "s.a"}

_FIELD_LABELS = {
    "name": "Nome",
    "document": "CPF/CNPJ",
    "birth_date": "Data de nascimento",
    "id_doc_type": "Tipo do documento",
    "id_doc_number": "Número do documento",
    "id_doc_expiry": "Validade",
    "id_doc_rg": "Identidade",
    "id_doc_issuer": "Órgão emissor",
    "id_doc_issuer_state": "UF do órgão",
    "phone": "Telefone",
    "email": "E-mail",
    "postal_code": "CEP",
    "street": "Rua",
    "number": "Número",
    "complement": "Complemento",
    "district": "Bairro",
    "city": "Cidade",
    "state": "Estado",
}

_SYSTEM_PROMPT = (
    "Você é um assistente especializado em extrair dados cadastrais de documentos oficiais brasileiros "
    "(CNH física ou digital, RG, CIN — Carteira de Identidade Nacional, Cartão CNPJ da Receita Federal, "
    "Comprovante de Situação Cadastral no CPF, Extrato CAF e comprovantes de residência como contas de luz/água).\n"
    "Regras obrigatórias:\n"
    "1. Extraia APENAS informações claramente legíveis no documento enviado.\n"
    "2. NUNCA chute, complete ou invente campos que não estejam visíveis ou estejam borrados.\n"
    "3. Em CNH ou RG, extraia o nome do titular (não confunda com filiação/pai/mãe), o CPF (11 dígitos) "
    "e a data de nascimento (DD/MM/AAAA). Não confunda data de emissão, validade ou 1ª habilitação com data de nascimento.\n"
    "4. Em Cartão CNPJ, extraia a razão social em `name`, o CNPJ (14 dígitos) em `document`, e o endereço completo.\n"
    "5. Em comprovante de residência, extraia o nome do titular (se claro) e o endereço completo (CEP, rua, número, bairro, cidade, UF).\n"
    "6. `id_doc_number` é o número do próprio documento, nunca o CPF (a exceção é a CIN, cujo número é o CPF). "
    "Na CNH é o campo Nº REGISTRO, com 11 dígitos; não use o número do espelho, o RENACH nem o código de segurança. No RG é o REGISTRO GERAL.\n"
    "7. `id_doc_expiry` é a data de VALIDADE do documento; não confunda com emissão. O RG antigo não tem validade.\n"
    "8. Na CNH, o campo DOC. IDENTIDADE / ÓRG. EMISSOR / UF vai separado em `id_doc_rg`, `id_doc_issuer` e `id_doc_issuer_state`. "
    "No RG e na CIN, preencha só o órgão e a UF que emitiram o documento.\n"
    "9. Em Cartão CNPJ, comprovantes e CAF, deixe todos os campos `id_doc_*` vazios.\n"
    "10. Documento pessoal (CNH, RG, CIN) não tem endereço: o local de emissão e a naturalidade não são o endereço do titular.\n"
    "11. Retorne string vazia para qualquer campo ausente ou ilegível."
)

_TOOL_SPEC = {
    "name": "extrair_dados_cliente",
    "description": "Retorna os campos cadastrais lidos do documento oficial do cliente.",
    "input_schema": {
        "type": "object",
        "properties": {
            "document_type": {
                "type": "string",
                "description": "Tipo identificado: CNH, RG / CIN, Cartão CNPJ, Comprovante CPF, Comprovante de residência, CAF ou Documento oficial.",
            },
            "name": {"type": "string", "description": "Nome completo do titular ou razão social."},
            "document": {"type": "string", "description": "CPF (11 dígitos) ou CNPJ (14 dígitos) do titular."},
            "birth_date": {"type": "string", "description": "Data de nascimento no formato DD/MM/AAAA (somente PF)."},
            "id_doc_type": {
                "type": "string",
                "enum": ["", "cnh", "rg", "cin", "passaporte", "rnm", "profissional"],
                "description": "Tipo do documento de identificação; vazio para Cartão CNPJ, comprovantes e CAF. cin = Carteira de Identidade Nacional; rnm = Registro Nacional Migratório; profissional = CREA, OAB, CRMV e outros conselhos.",
            },
            "id_doc_number": {"type": "string", "description": "Número do documento de identificação (CNH: Nº Registro, 11 dígitos; RG: Registro Geral)."},
            "id_doc_expiry": {"type": "string", "description": "Validade do documento no formato DD/MM/AAAA, se constar."},
            "id_doc_rg": {"type": "string", "description": "Somente na CNH: número do documento de identidade impresso nela, sem órgão nem UF."},
            "id_doc_issuer": {"type": "string", "description": "Órgão emissor da identidade (ex.: SSP, DETRAN, PC). Na CNH, o órgão do documento de identidade, não o DETRAN que emitiu a CNH."},
            "id_doc_issuer_state": {"type": "string", "description": "UF do órgão emissor da identidade, 2 letras."},
            "phone": {"type": "string", "description": "Telefone com DDD, se constar no documento."},
            "email": {"type": "string", "description": "E-mail, se constar no documento."},
            "postal_code": {"type": "string", "description": "CEP (8 dígitos), se constar."},
            "street": {"type": "string", "description": "Logradouro (rua, avenida, fazenda, rodovia)."},
            "number": {"type": "string", "description": "Número do imóvel/endereço ou S/N."},
            "complement": {"type": "string", "description": "Complemento (sala, apto, lote, bloco)."},
            "district": {"type": "string", "description": "Bairro ou zona rural."},
            "city": {"type": "string", "description": "Município/cidade."},
            "state": {"type": "string", "description": "Sigla da UF com 2 letras (ex.: BA, MG, SP)."},
        },
        "required": ["document_type"],
    },
}


class ClientDocReaderError(Exception):
    def __init__(self, message: str, *, status_code: int = 422) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def _digits(val: Any) -> str:
    return re.sub(r"\D+", "", str(val or ""))


def _is_valid_cpf(d: str) -> bool:
    if len(d) != 11 or len(set(d)) == 1:
        return False
    for pos in (9, 10):
        total = sum(int(d[i]) * (pos + 1 - i) for i in range(pos))
        exp = (total * 10) % 11
        if exp == 10:
            exp = 0
        if int(d[pos]) != exp:
            return False
    return True


def _is_valid_cnpj(d: str) -> bool:
    if len(d) != 14 or len(set(d)) == 1:
        return False
    w1 = (5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
    w2 = (6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
    for pos, weights in ((12, w1), (13, w2)):
        rem = sum(int(d[i]) * weights[i] for i in range(pos)) % 11
        exp = 0 if rem < 2 else 11 - rem
        if int(d[pos]) != exp:
            return False
    return True


def _fmt_doc(d: str) -> str:
    if len(d) == 11:
        return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}"
    if len(d) == 14:
        return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"
    return ""


def _fmt_phone(raw: Any) -> str:
    d = _digits(raw)
    if len(d) == 13 and d.startswith("55"):
        d = d[2:]
    elif len(d) == 12 and d.startswith("55"):
        d = d[2:]
    if len(d) == 11:
        return f"({d[:2]}) {d[2:7]}-{d[7:]}"
    if len(d) == 10:
        return f"({d[:2]}) {d[2:6]}-{d[6:]}"
    return ""


def _clean_name(raw: Any) -> str:
    txt = re.sub(r"\s+", " ", str(raw or "")).strip()[:160]
    if not txt:
        return ""
    if txt.isupper() or txt.islower():
        words = []
        for idx, w in enumerate(txt.split(" ")):
            low = w.lower()
            if low in _UPPER_SUFFIXES:
                words.append(w.upper())
            elif idx > 0 and low in _LOWER_PARTICLES:
                words.append(low)
            else:
                words.append(w.capitalize())
        return " ".join(words)
    return txt


def _clean_birth_date(raw: Any) -> tuple[str, str]:
    """Retorna `(iso_yyyy_mm_dd, br_dd_mm_yyyy)` ou `('', '')` se inválido."""
    s = str(raw or "").strip()
    if not s:
        return "", ""
    m_br = re.search(r"(\d{2})[/.\-](\d{2})[/.\-](\d{4})", s)
    if m_br:
        d, mo, y = int(m_br.group(1)), int(m_br.group(2)), int(m_br.group(3))
    else:
        m_iso = re.search(r"(\d{4})-(\d{2})-(\d{2})", s)
        if not m_iso:
            return "", ""
        y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
    try:
        dt = date(y, mo, d)
    except ValueError:
        return "", ""
    if y < 1900 or dt > date.today():
        return "", ""
    return dt.isoformat(), f"{d:02d}/{mo:02d}/{y:04d}"


def _clean_id_doc(raw: dict[str, Any], cpf: str) -> dict[str, str]:
    """Documento de identificação lido: só o que o tipo tem e com formato possível."""
    from app.services import area_records

    empty = dict.fromkeys(("id_doc_type", "id_doc_number", "id_doc_expiry", "id_doc_rg", "id_doc_issuer", "id_doc_issuer_state"), "")
    kind = str(raw.get("id_doc_type") or "").strip().lower()
    if kind not in area_records.ID_DOC_TYPES:
        return empty
    has = area_records.ID_DOC_TYPES[kind][1]
    code = lambda v: re.sub(r"[^0-9A-Za-z./-]", "", str(v or "")).upper()[:30]  # noqa: E731
    number = code(raw.get("id_doc_number"))
    if kind == "cnh":
        number = _digits(number)
        if len(number) != 11:
            number = ""
    if kind == "cin":
        number = _fmt_doc(cpf) or (_fmt_doc(_digits(number)) if _is_valid_cpf(_digits(number)) else "")
    elif cpf and _digits(number) == cpf:  # o CPF impresso não é o número do documento
        number = ""
    try:
        expiry = area_records.fmt_birth_date(area_records.parse_expiry(raw.get("id_doc_expiry"))) if "expiry" in has else ""
    except area_records.AreaRecordError:
        expiry = ""
    issuer, state = area_records.clean_issuer(raw.get("id_doc_issuer"), raw.get("id_doc_issuer_state")) if "issuer" in has else ("", "")
    found = {
        "id_doc_number": number, "id_doc_expiry": expiry,
        "id_doc_rg": code(raw.get("id_doc_rg")) if "rg" in has else "",
        "id_doc_issuer": issuer, "id_doc_issuer_state": state,
    }
    return {"id_doc_type": kind, **found} if any(found.values()) else empty


def _sanitize_fields(raw: dict[str, Any]) -> dict[str, Any]:
    from app.services.area_records import ID_DOC_TYPES
    from app.services.ibge_municipalities import get_state_name

    name = _clean_name(raw.get("name"))
    doc_d = _digits(raw.get("document"))
    valid_doc = doc_d if (_is_valid_cpf(doc_d) or _is_valid_cnpj(doc_d)) else ""
    birth_iso, birth_br = _clean_birth_date(raw.get("birth_date"))
    if len(valid_doc) == 14:
        birth_iso, birth_br = "", ""
    phone = _fmt_phone(raw.get("phone"))
    email = re.sub(r"\s+", "", str(raw.get("email") or "")).strip().lower()[:160]
    if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        email = ""
    cep_d = _digits(raw.get("postal_code"))
    postal_code = f"{cep_d[:5]}-{cep_d[5:]}" if len(cep_d) == 8 else ""
    state = re.sub(r"[^A-Za-z]", "", str(raw.get("state") or "")).upper()[:2]
    if state and not get_state_name(state):
        state = ""

    clean = {
        "name": name,
        "document": valid_doc,
        "document_label": _fmt_doc(valid_doc),
        "birth_date": birth_iso,
        "birth_date_label": birth_br,
        **_clean_id_doc(raw, valid_doc if len(valid_doc) == 11 else ""),
        "phone": phone,
        "email": email,
        "postal_code": postal_code,
        "street": _clean_name(raw.get("street"))[:180],
        "number": re.sub(r"\s+", " ", str(raw.get("number") or "")).strip()[:20],
        "complement": re.sub(r"\s+", " ", str(raw.get("complement") or "")).strip()[:120],
        "district": _clean_name(raw.get("district"))[:120],
        "city": _clean_name(raw.get("city"))[:120],
        "state": state,
    }
    if str(raw.get("id_doc_type") or "").strip().lower() in ID_DOC_TYPES:
        # documento pessoal não traz endereço: a cidade impressa é a de emissão ou a de nascimento
        clean.update(dict.fromkeys(("postal_code", "street", "number", "complement", "district", "city", "state"), ""))
    filled_keys = [k for k in _FIELD_LABELS if clean.get(k)]
    return {
        "document_type": re.sub(r"\s+", " ", str(raw.get("document_type") or "Documento oficial")).strip()[:60] or "Documento oficial",
        "file_label": ID_DOC_TYPES[clean["id_doc_type"]][0] if clean["id_doc_type"] else re.sub(r"\s*\(.*", "", re.sub(r"\s+", " ", str(raw.get("document_type") or ""))).strip()[:50] or "Documento",
        "fields": clean,
        "filled_keys": filled_keys,
        "filled_labels": [_FIELD_LABELS[k] for k in filled_keys],
    }


def _parse_local_pdf_text(text: str) -> dict[str, Any] | None:
    """Tenta extrair dados de PDFs digitais estruturados (Cartão CNPJ, Comprovante CPF, CAF) sem custo de IA."""
    if not text or len(text.strip()) < 40:
        return None
    up = text.upper()
    out: dict[str, Any] = {}

    if "CADASTRO NACIONAL DA PESSOA JUR" in up or "COMPROVANTE DE INSCRI" in up and "CNPJ" in up:
        out["document_type"] = "Cartão CNPJ"
        m_cnpj = re.search(r"\b(\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2})\b", text)
        if m_cnpj:
            out["document"] = m_cnpj.group(1)
        m_name = re.search(r"NOME\s+EMPRESARIAL\s*[\r\n]+([^\r\n]{3,140})", text, flags=re.IGNORECASE)
        if m_name:
            out["name"] = m_name.group(1)
        m_cep = re.search(r"\bCEP\s*[\r\n:]*\s*(\d{2}\.?\d{3}-?\d{3})", text, flags=re.IGNORECASE)
        if m_cep:
            out["postal_code"] = m_cep.group(1)
        m_log = re.search(r"LOGRADOURO\s*[\r\n]+([^\r\n]{3,120})", text, flags=re.IGNORECASE)
        if m_log:
            out["street"] = m_log.group(1)
        m_num = re.search(r"N[UÚ]MERO\s*[\r\n]+([^\r\n]{1,20})", text, flags=re.IGNORECASE)
        if m_num:
            out["number"] = m_num.group(1)
        m_bai = re.search(r"BAIRRO/DISTRITO\s*[\r\n]+([^\r\n]{2,80})", text, flags=re.IGNORECASE)
        if m_bai:
            out["district"] = m_bai.group(1)
        m_mun = re.search(r"MUNIC[IÍ]PIO\s*[\r\n]+([^\r\n]{2,80})", text, flags=re.IGNORECASE)
        if m_mun:
            out["city"] = m_mun.group(1)
        m_uf = re.search(r"\bUF\s*[\r\n]+([A-Z]{2})\b", text, flags=re.IGNORECASE)
        if m_uf:
            out["state"] = m_uf.group(1)
    elif "COMPROVANTE DE SITUA" in up and "CPF" in up:
        out["document_type"] = "Comprovante CPF"
        m_cpf = re.search(r"\b(\d{3}\.\d{3}\.\d{3}-\d{2})\b", text)
        if m_cpf:
            out["document"] = m_cpf.group(1)
        m_name = re.search(r"Nome\s*:\s*([^\r\n]{3,120})", text, flags=re.IGNORECASE)
        if m_name:
            out["name"] = m_name.group(1)
        m_nasc = re.search(r"Data\s+de\s+Nascimento\s*:\s*(\d{2}/\d{2}/\d{4})", text, flags=re.IGNORECASE)
        if m_nasc:
            out["birth_date"] = m_nasc.group(1)
    else:
        return None

    sanitized = _sanitize_fields(out)
    # Só aceita extração local se extraiu nome + CPF/CNPJ válidos
    if sanitized["fields"]["name"] and sanitized["fields"]["document"]:
        sanitized["engine"] = "local"
        return sanitized
    return None


def _prepare_image_jpeg(raw_bytes: bytes) -> tuple[bytes, str]:
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            img = ImageOps.exif_transpose(img)
            if img.mode not in ("RGB", "L"):
                img = img.convert("RGB")
            elif img.mode == "L":
                img = img.convert("RGB")
            w, h = img.size
            if max(w, h) > MAX_IMAGE_SIDE_PX:
                img.thumbnail((MAX_IMAGE_SIDE_PX, MAX_IMAGE_SIDE_PX), Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=85, optimize=True)
            return buf.getvalue(), "image/jpeg"
    except Exception as exc:
        raise ClientDocReaderError("Não consegui abrir esta imagem. Envie uma foto JPG, PNG, WEBP ou um PDF.", status_code=422) from exc


def _call_haiku_reader(
    payload_bytes: bytes,
    media_type: str,
    *,
    is_pdf: bool,
    settings: Settings | None = None,
) -> dict[str, Any]:
    api_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        raise ClientDocReaderError("Leitura automática por foto não está configurada neste ambiente.", status_code=503)

    cfg = settings or get_settings()
    model = (os.getenv("SISGEO_VISION_FAST_MODEL") or getattr(cfg, "sisgeo_vision_fast_model", "") or ai_models.ANTHROPIC_FAST_DEFAULT).strip()
    if "haiku" not in model:
        model = ai_models.ANTHROPIC_FAST_DEFAULT

    import anthropic

    b64 = base64.standard_b64encode(payload_bytes).decode("ascii")
    if is_pdf:
        media_block = {
            "type": "document",
            "source": {"type": "base64", "media_type": "application/pdf", "data": b64},
        }
    else:
        media_block = {
            "type": "image",
            "source": {"type": "base64", "media_type": media_type, "data": b64},
        }

    client = anthropic.Anthropic(api_key=api_key, timeout=30.0, max_retries=1)
    try:
        resp = client.messages.create(
            model=model,
            max_tokens=4000,  # o Haiku 5.5 pensa antes de responder e isso conta no limite
            output_config={"effort": "low"},
            system=_SYSTEM_PROMPT,
            tools=[_TOOL_SPEC],
            tool_choice=ai_models.anthropic_tool_choice(model, "extrair_dados_cliente"),
            messages=[
                {
                    "role": "user",
                    "content": [
                        media_block,
                        {"type": "text", "text": "Leia este documento oficial do cliente e preencha os campos cadastrais visíveis."},
                    ],
                }
            ],
        )
    except Exception as exc:
        logger.warning("Falha na leitura de documento do cliente via Haiku: %s (%s)", type(exc).__name__, getattr(exc, "status_code", "-"))
        raise ClientDocReaderError("Não foi possível ler o documento agora. Tente novamente ou digite à mão.", status_code=502) from exc

    for block in getattr(resp, "content", []) or []:
        if getattr(block, "type", "") == "tool_use" and getattr(block, "name", "") == "extrair_dados_cliente":
            inp = getattr(block, "input", None)
            if isinstance(inp, dict):
                return inp
    return {}


def read_client_document(
    file_bytes: bytes,
    filename: str = "",
    *,
    content_type: str = "",
    ai_caller: Callable[..., dict[str, Any]] | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Lê foto ou PDF de documento oficial (CNH, RG, CIN, Cartão CNPJ, comprovante) e devolve campos validados."""
    if not file_bytes:
        raise ClientDocReaderError("Selecione uma foto ou PDF do documento.", status_code=422)
    if len(file_bytes) > MAX_CLIENT_DOC_BYTES:
        raise ClientDocReaderError("O arquivo passa de 10 MB. Envie uma foto ou PDF menor.", status_code=422)

    is_pdf = file_bytes.lstrip().startswith(b"%PDF") or (content_type or "").lower() == "application/pdf" or filename.lower().endswith(".pdf")
    if is_pdf:
        if not file_bytes.lstrip().startswith(b"%PDF"):
            raise ClientDocReaderError("Arquivo PDF inválido. Confira e envie novamente.", status_code=422)
        from app.services import document_reader

        local_txt = document_reader.pdf_text(file_bytes)
        local_res = _parse_local_pdf_text(local_txt)
        if local_res is not None:
            return local_res
        payload_bytes, media_type = file_bytes, "application/pdf"
    else:
        payload_bytes, media_type = _prepare_image_jpeg(file_bytes)

    caller = ai_caller or _call_haiku_reader
    raw_ai = caller(payload_bytes, media_type, is_pdf=is_pdf, settings=settings)
    result = _sanitize_fields(raw_ai if isinstance(raw_ai, dict) else {})
    result["engine"] = "haiku"
    if not result["filled_keys"]:
        raise ClientDocReaderError(
            "Não consegui identificar os dados nesse documento. Tente uma foto mais nítida, bem iluminada e sem reflexos.",
            status_code=422,
        )
    return result
