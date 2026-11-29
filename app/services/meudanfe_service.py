"""Integração com a API v2 do MeuDanfe e repositório centralizado global de NF-e.

Arquitetura:
- Repositório global (``central_nfe_documents``) independente de organização, fazenda ou usuário.
- Consulta local-first por chave de acesso de 44 dígitos (com validação de formato, modelo 55 e DV módulo 11).
- Controle de concorrência single-flight por chave (evita chamadas simultâneas duplicadas ao MeuDanfe).
- Conformidade com os termos do MeuDanfe:
  * Throttling de saída (máx. ~2 req/s).
  * Intervalo mínimo >= 1,5s entre polls de status em ``PUT /v2/fd/add/{chave}``.
  * Cooldown temporário para chaves com erro/não encontradas.
- Reaproveita ``ExtractedPurchaseNote`` e ``normalize_purchase_for_wizard`` de ``app.services.purchase_import``.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any
from weakref import WeakValueDictionary

import httpx
from lxml import etree
from sqlalchemy import case, func
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.models.nfe_repository import CentralNfeDocument, CentralNfeLookupLog, PurchaseNoteReadMetric
from app.services.nfe_key_checksum import calculate_check_digit as _compute_mod11_dv
from app.services.nfe_work_lock import try_work_lock
from app.services.purchase_import import (
    ExtractedPurchaseItem,
    ExtractedPurchaseNote,
    ExtractedPurchasePayment,
)

logger = logging.getLogger(__name__)

_KEY_REGEX = re.compile(r"^[0-9]{6}[A-Z0-9]{12}[0-9]{26}$")
_PACK_SIZE_RE = re.compile(
    r"(?:SC|SACO|GL|GALAO|GALÃO|BD|BALDE|BB|BOMBONA|FR|FRASCO|LT|LATA|CX|PCT|EMB)?\s*"
    r"(\d+(?:[.,]\d+)?)\s*(KG|G|L|LT|ML|T|TON)\b",
    re.IGNORECASE,
)

# Controles em memória (processo) para single-flight, throttling e cooldown de falhas
_locks_guard = threading.Lock()
# Consultas por chave simultâneas por processo (separadas da leitura de arquivos).
key_lookup_slots = threading.BoundedSemaphore(3)
_key_locks = WeakValueDictionary()
_rate_guard = threading.Lock()
_last_external_call_ts: float = 0.0
_MIN_EXTERNAL_GAP_SECONDS = 0.5  # <= 2 req/s conforme recomendação oficial do MeuDanfe

_FAILURE_COOLDOWN_SECONDS = 10 * 60  # 10 min para não insistir na mesma chave com falha

_user_rate_guard = threading.Lock()
_user_rate_hits: dict[str, list[float]] = {}
_last_rate_cleanup = 0.0


class MeuDanfeError(ValueError):
    """Erro operacional amigável em pt-BR para retorno ao usuário."""

    def __init__(self, message: str, *, status_code: int = 422, outcome: str = "error", provider_status: str | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.outcome = outcome
        self.provider_status = provider_status


@dataclass
class NfeLookupOutcome:
    document: CentralNfeDocument
    source: str  # "local_cache" | "meudanfe_api"
    extracted: ExtractedPurchaseNote
    cost_brl: float
    saved_brl: float
    duration_ms: int


# ------------------------------------------------------------------ Validação da chave de acesso

def normalize_and_validate_access_key(raw_key: str | None) -> str:
    """Limpa e valida a chave de acesso de 44 caracteres da NF-e (modelo 55 + DV módulo 11)."""
    cleaned = re.sub(r"[^0-9A-Za-z]", "", (raw_key or "").strip()).upper()
    if len(cleaned) != 44:
        raise MeuDanfeError(
            f"A chave de acesso precisa ter exatamente 44 dígitos (você informou {len(cleaned)}).",
            status_code=400,
            outcome="error",
            provider_status="INVALID_KEY_LENGTH",
        )
    if not _KEY_REGEX.match(cleaned):
        raise MeuDanfeError(
            "Formato de chave de acesso inválido. Confira os 44 dígitos do DANFE.",
            status_code=400,
            outcome="error",
            provider_status="INVALID_KEY_FORMAT",
        )
    model_code = cleaned[20:22]
    if model_code != "55":
        label = {"65": "NFC-e (cupom fiscal)", "57": "CT-e (conhecimento de transporte)"}.get(
            model_code, f"modelo {model_code}"
        )
        raise MeuDanfeError(
            f"Esta chave é de um documento {label}. A consulta automática por chave suporta apenas NF-e (modelo 55).",
            status_code=400,
            outcome="error",
            provider_status="UNSUPPORTED_MODEL",
        )
    if cleaned.isdigit():
        expected_dv = _compute_mod11_dv(cleaned[:43])
        if cleaned[43] != expected_dv:
            raise MeuDanfeError(
                "Chave de acesso inválida (dígito verificador não confere). Confira os números digitados.",
                status_code=400,
                outcome="error",
                provider_status="INVALID_DV",
            )
    return cleaned


def mask_access_key(key: str) -> str:
    """Formata chave para exibição segura/legível em logs e tabelas."""
    k = (key or "").strip()
    if len(k) != 44:
        return k
    return f"{k[:6]}…{k[20:22]}…{k[-8:]}"


# ------------------------------------------------------------------ Controles de taxa, cooldown e single-flight

def _get_key_lock(access_key: str) -> threading.Lock:
    with _locks_guard:
        lock = _key_locks.get(access_key)
        if lock is None:
            lock = threading.Lock()
            _key_locks[access_key] = lock
        return lock


def _check_user_rate_limit(scope_key: str, max_per_hour: int) -> None:
    global _last_rate_cleanup
    if max_per_hour <= 0:
        return
    now = time.time()
    window = 3600.0
    with _user_rate_guard:
        if now - _last_rate_cleanup >= 300:
            expired = [key for key, times in _user_rate_hits.items() if not times or times[-1] <= now - window]
            for key in expired:
                del _user_rate_hits[key]
            _last_rate_cleanup = now
        hits = [t for t in _user_rate_hits.get(scope_key, []) if now - t < window]
        if len(hits) >= max_per_hour:
            raise MeuDanfeError(
                "Limite temporário de consultas por chave atingido. Aguarde alguns minutos ou anexe o PDF/foto da nota.",
                status_code=429,
                outcome="rate_limited",
                provider_status="RATE_LIMITED",
            )
        hits.append(now)
        _user_rate_hits[scope_key] = hits


def _previous_pending_or_raise(db: Session, access_key: str) -> str | None:
    now = datetime.now(timezone.utc)
    last = (
        db.query(CentralNfeLookupLog)
        .filter(
            CentralNfeLookupLog.access_key == access_key,
            CentralNfeLookupLog.source == "meudanfe_api",
            CentralNfeLookupLog.outcome != "success",
            CentralNfeLookupLog.created_at >= now - timedelta(seconds=_FAILURE_COOLDOWN_SECONDS),
        )
        .order_by(CentralNfeLookupLog.created_at.desc(), CentralNfeLookupLog.id.desc())
        .first()
    )
    if not last:
        return
    created = last.created_at
    elapsed = (now - (created if created.tzinfo else created.replace(tzinfo=timezone.utc))).total_seconds()
    reason = last.provider_status
    if reason in {"WAITING", "SEARCHING"}:
        if elapsed < 15:
            raise MeuDanfeError(
                "A consulta da nota ainda está em andamento. Tente novamente em instantes.",
                status_code=202, outcome="pending", provider_status=reason,
            )
        return reason
    if reason in {"NOT_FOUND", "ERROR"}:
        raise MeuDanfeError(
            "A nota ainda não está disponível para consulta.",
            status_code=422, outcome=last.outcome, provider_status="COOLDOWN" if reason == "NOT_FOUND" else reason,
        )
    if elapsed < 30:
        status_code = 429 if last.outcome == "rate_limited" else 503
        raise MeuDanfeError(
            "A consulta está indisponível neste momento. Tente novamente em instantes.",
            status_code=status_code, outcome=last.outcome, provider_status=reason,
        )
    return None


def _throttle_external_call() -> None:
    global _last_external_call_ts
    with _rate_guard:
        now = time.monotonic()
        wait = _MIN_EXTERNAL_GAP_SECONDS - (now - _last_external_call_ts)
        if wait > 0:
            time.sleep(wait)
        _last_external_call_ts = time.monotonic()


def is_meudanfe_configured(settings: Settings | None = None) -> bool:
    cfg = settings or get_settings()
    return bool(cfg.meudanfe_enabled and (cfg.meudanfe_api_key or "").strip())


# ------------------------------------------------------------------ Cliente HTTP MeuDanfe API v2

def fetch_nfe_from_meudanfe(
    access_key: str,
    *,
    settings: Settings | None = None,
    sleep_fn=time.sleep,
    previous_pending: str | None = None,
) -> dict[str, Any]:
    """Consulta a NF-e na API v2 do MeuDanfe (PUT /fd/add/{chave} + GET /fd/get/xml/{chave})."""
    cfg = settings or get_settings()
    if not cfg.meudanfe_enabled:
        raise MeuDanfeError(
            "A consulta automática pela chave de acesso (MeuDanfe) está desativada no momento.",
            status_code=503,
            outcome="disabled",
            provider_status="DISABLED",
        )
    api_key = (cfg.meudanfe_api_key or "").strip()
    if not api_key:
        raise MeuDanfeError(
            "A chave de API do MeuDanfe não está configurada neste ambiente.",
            status_code=503,
            outcome="disabled",
            provider_status="MISSING_API_KEY",
        )

    base_url = (cfg.meudanfe_api_base_url or "https://api.meudanfe.com.br/v2").rstrip("/")
    headers = {"Api-Key": api_key, "Accept": "application/json"}
    timeout = float(cfg.meudanfe_timeout_seconds or 20.0)
    poll_interval = max(1.1, float(cfg.meudanfe_poll_interval_seconds or 1.5))
    max_attempts = max(1, min(12, int(cfg.meudanfe_max_poll_attempts or 8)))

    add_url = f"{base_url}/fd/add/{access_key}"
    xml_url = f"{base_url}/fd/get/xml/{access_key}"

    add_payload: dict[str, Any] = {}
    pending_status = previous_pending
    deadline = time.monotonic() + 32

    def pending_error():
        return MeuDanfeError(
            "A consulta da nota ainda está em andamento. Tente novamente em instantes.",
            status_code=202, outcome="pending", provider_status=pending_status or "WAITING",
        )

    with httpx.Client(timeout=timeout) as client:
        for attempt in range(1, max_attempts + 1):
            _throttle_external_call()
            try:
                remaining = deadline - time.monotonic()
                if pending_status and remaining <= 0:
                    raise pending_error()
                resp = client.put(add_url, headers=headers, timeout=min(timeout, max(0.5, remaining)))
            except httpx.TimeoutException as exc:
                # Um PUT sem resposta ainda pode ter iniciado uma consulta.
                raise pending_error() from exc
            except httpx.HTTPError as exc:
                if pending_status:
                    raise pending_error() from exc
                raise MeuDanfeError(
                    "Não foi possível conectar ao serviço de consulta de NF-e agora. Tente novamente.",
                    status_code=502,
                    outcome="error",
                    provider_status="CONNECTION_ERROR",
                ) from exc

            if resp.status_code == 400:
                raise MeuDanfeError(
                    "Chave de acesso rejeitada pelo MeuDanfe. Confira os 44 dígitos.",
                    status_code=400,
                    outcome="error",
                    provider_status="HTTP_400",
                )
            if resp.status_code in (401, 403):
                raise MeuDanfeError(
                    "Credencial da API MeuDanfe inválida ou substituída. Avise o administrador do sistema.",
                    status_code=502,
                    outcome="error",
                    provider_status=f"HTTP_{resp.status_code}",
                )
            if resp.status_code == 402:
                raise MeuDanfeError(
                    "Saldo de consultas no MeuDanfe esgotado. Avise o administrador do sistema ou anexe o PDF/foto da nota.",
                    status_code=503,
                    outcome="error",
                    provider_status="HTTP_402",
                )
            if resp.status_code == 429:
                raise MeuDanfeError(
                    "Limite temporário de consultas atingido.",
                    status_code=429, outcome="rate_limited", provider_status="HTTP_429",
                )
            if resp.status_code >= 500:
                if pending_status:
                    raise pending_error()
                raise MeuDanfeError(
                    "O servidor do MeuDanfe retornou um erro temporário. Tente novamente em alguns instantes.",
                    status_code=502,
                    outcome="error",
                    provider_status=f"HTTP_{resp.status_code}",
                )
            if resp.status_code != 200:
                if pending_status:
                    raise pending_error()
                raise MeuDanfeError(
                    f"Resposta inesperada ao consultar a NF-e (HTTP {resp.status_code}).",
                    status_code=502,
                    outcome="error",
                    provider_status=f"HTTP_{resp.status_code}",
                )

            try:
                add_payload = resp.json()
            except ValueError as exc:
                if pending_status:
                    raise pending_error() from exc
                raise MeuDanfeError(
                    "Resposta inválida recebida da API do MeuDanfe.",
                    status_code=502,
                    outcome="error",
                    provider_status="INVALID_JSON",
                ) from exc

            status_val = str(add_payload.get("status") or "").strip().upper()
            if status_val == "OK":
                break
            if status_val == "NOT_FOUND":
                msg = (
                    "Nota fiscal não encontrada na Receita Federal para esta chave. "
                    "Verifique os números ou tente novamente mais tarde se a nota acabou de ser emitida."
                )
                raise MeuDanfeError(msg, status_code=404, outcome="not_found", provider_status="NOT_FOUND")
            if status_val == "ERROR":
                msg = (
                    "Não foi possível obter esta NF-e na Receita Federal no momento. "
                    "Você pode anexar o PDF ou foto do DANFE para leitura automática."
                )
                raise MeuDanfeError(msg, status_code=422, outcome="error", provider_status="ERROR")
            if status_val in ("WAITING", "SEARCHING"):
                pending_status = status_val
                if attempt < max_attempts and time.monotonic() + poll_interval < deadline:
                    sleep_fn(poll_interval)
                    continue
                raise pending_error()
            if pending_status:
                raise pending_error()
            raise MeuDanfeError(
                f"Status inesperado retornado pela consulta da NF-e ({status_val or 'desconhecido'}).",
                status_code=502,
                outcome="error",
                provider_status=status_val or "UNKNOWN",
            )

        # Download do XML (endpoint gratuito após status OK)
        _throttle_external_call()
        try:
            xml_resp = client.get(xml_url, headers=headers, timeout=min(timeout, max(.5, deadline - time.monotonic())))
        except httpx.HTTPError as exc:
            raise MeuDanfeError(
                "A nota foi localizada, mas falhou ao baixar o XML. Tente novamente em instantes.",
                status_code=502,
                outcome="error",
                provider_status="XML_DOWNLOAD_ERROR",
            ) from exc

        if xml_resp.status_code != 200:
            raise MeuDanfeError(
                f"Não foi possível baixar o XML da NF-e (HTTP {xml_resp.status_code}).",
                status_code=502,
                outcome="error",
                provider_status=f"XML_HTTP_{xml_resp.status_code}",
            )
        try:
            xml_payload = xml_resp.json()
        except ValueError as exc:
            raise MeuDanfeError(
                "O download do XML retornou um formato inesperado.",
                status_code=502,
                outcome="error",
                provider_status="XML_INVALID_JSON",
            ) from exc

        raw_xml = str(xml_payload.get("data") or "").strip()
        if not raw_xml or "<" not in raw_xml:
            raise MeuDanfeError(
                "O MeuDanfe não retornou o conteúdo XML desta nota fiscal.",
                status_code=502,
                outcome="error",
                provider_status="EMPTY_XML",
            )

        return {
            "raw_xml": raw_xml,
            "xml_payload": xml_payload,
            "add_payload": add_payload,
            "document_type": str(xml_payload.get("type") or add_payload.get("type") or "NFE").upper()[:16],
            "response_format": str(xml_payload.get("format") or "XML").upper()[:16],
        }


# ------------------------------------------------------------------ Parser seguro de XML NF-e

def _safe_xml_root(xml_text: str):
    parser = etree.XMLParser(resolve_entities=False, load_dtd=False, no_network=True, huge_tree=False)
    try:
        return etree.fromstring(xml_text.encode("utf-8"), parser)
    except Exception as exc:
        raise MeuDanfeError(
            "O XML da nota fiscal está malformado e não pôde ser interpretado.",
            status_code=422,
            outcome="error",
            provider_status="XML_PARSE_ERROR",
        ) from exc


def _xpath_text(node, expr: str) -> str:
    res = node.xpath(expr)
    if not res:
        return ""
    first = res[0]
    if isinstance(first, str):
        return first.strip()
    return (first.text or "").strip()


def _to_float(raw: str | None) -> float | None:
    text = (raw or "").strip().replace(",", ".")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _guess_item_type_from_nfe(name: str, ncm: str) -> str | None:
    ncm_clean = re.sub(r"\D", "", ncm or "")
    low = (name or "").lower()
    if ncm_clean.startswith(("2710", "2711")) or any(
        kw in low for kw in ("diesel", "gasolina", "etanol", "arla", "oleo ", "óleo ", "lubrificante", "graxa")
    ):
        return "combustivel"
    if ncm_clean.startswith(("3101", "3102", "3103", "3104", "3105", "3808", "2521", "2522", "1209")) or any(
        kw in low
        for kw in (
            "adubo", "fertiliz", "npk", "ureia", "uréia", "calcario", "calcário", "gesso",
            "fungicida", "herbicida", "inseticida", "acaricida", "adjuvante", "foliar",
            "semente", "muda", "boro", "zinco", "cobre", "enxofre", "fosfato", "potassio", "potássio",
        )
    ):
        return "insumo_agricola"
    if any(
        kw in low
        for kw in (
            "luva", "bota", "epi", "mascara", "máscara", "oculos", "óculos", "lona", "sacaria",
            "saco ", "ferramenta", "parafuso", "corrente", "mangueira", "filtro", "peca", "peça",
            "rocadeira", "roçadeira", "pulverizador",
        )
    ):
        return "suprimento"
    return None


def _extract_pack_info(description: str, ucom: str, qcom: float | None, vuncom: float | None, vprod: float | None):
    """Infere packs, size_per_pack, unit e price_per_pack a partir do <prod> da NF-e."""
    unit = (ucom or "").strip()
    packs = qcom
    size = 1.0
    price = vuncom

    # Se a unidade comercial for embalagem (SC, GL, BD, BB, CX, UN, FR, LT, PCT) e a descrição indicar tamanho (ex.: 50KG, 5L)
    if unit.upper() in {"SC", "SACA", "SACO", "GL", "BD", "BB", "CX", "UN", "UND", "FR", "PCT", "EMB", "PC", "PÇ"}:
        match = _PACK_SIZE_RE.search(description or "")
        if match:
            try:
                detected_size = float(match.group(1).replace(",", "."))
                detected_unit = match.group(2)
                if detected_size > 0:
                    size = detected_size
                    unit = detected_unit
            except ValueError:
                pass

    if price is None and vprod is not None and packs and packs > 0:
        price = round(vprod / packs, 2)

    return packs, size, unit, price


def parse_nfe_xml(xml_text: str) -> tuple[dict[str, Any], ExtractedPurchaseNote]:
    """Lê o XML oficial da NF-e e retorna ``(metadados_repositorio, ExtractedPurchaseNote)``."""
    root = _safe_xml_root(xml_text)
    inf_list = root.xpath('.//*[local-name()="infNFe"]')
    inf = inf_list[0] if inf_list else root

    invoice_number = _xpath_text(inf, './/*[local-name()="ide"]/*[local-name()="nNF"]')
    invoice_series = _xpath_text(inf, './/*[local-name()="ide"]/*[local-name()="serie"]')
    dh_emi = (
        _xpath_text(inf, './/*[local-name()="ide"]/*[local-name()="dhEmi"]')
        or _xpath_text(inf, './/*[local-name()="ide"]/*[local-name()="dEmi"]')
    )
    issue_iso = dh_emi[:10] if len(dh_emi) >= 10 else ""
    issue_date_obj: date | None = None
    if issue_iso:
        try:
            issue_date_obj = date.fromisoformat(issue_iso)
        except ValueError:
            issue_iso = ""

    issuer_fant = _xpath_text(inf, './/*[local-name()="emit"]/*[local-name()="xFant"]')
    issuer_nome = _xpath_text(inf, './/*[local-name()="emit"]/*[local-name()="xNome"]')
    issuer_name = issuer_fant or issuer_nome
    issuer_doc = (
        _xpath_text(inf, './/*[local-name()="emit"]/*[local-name()="CNPJ"]')
        or _xpath_text(inf, './/*[local-name()="emit"]/*[local-name()="CPF"]')
    )

    total_vnf = _to_float(_xpath_text(inf, './/*[local-name()="total"]/*[local-name()="ICMSTot"]/*[local-name()="vNF"]'))
    total_vprod = _to_float(_xpath_text(inf, './/*[local-name()="total"]/*[local-name()="ICMSTot"]/*[local-name()="vProd"]'))
    extras = round(total_vnf - total_vprod, 2) if total_vnf is not None and total_vprod is not None else None

    items: list[ExtractedPurchaseItem] = []
    for det in inf.xpath('.//*[local-name()="det"]'):
        prod_nodes = det.xpath('./*[local-name()="prod"]')
        if not prod_nodes:
            continue
        prod = prod_nodes[0]
        xprod = _xpath_text(prod, './*[local-name()="xProd"]')
        if not xprod:
            continue
        ncm = _xpath_text(prod, './*[local-name()="NCM"]')
        ucom = _xpath_text(prod, './*[local-name()="uCom"]')
        qcom = _to_float(_xpath_text(prod, './*[local-name()="qCom"]'))
        vuncom = _to_float(_xpath_text(prod, './*[local-name()="vUnCom"]'))
        vprod = _to_float(_xpath_text(prod, './*[local-name()="vProd"]'))

        # Rastreabilidade (lote, fabricação, validade) se houver <rastro>
        batch = _xpath_text(prod, './*[local-name()="rastro"][1]/*[local-name()="nLote"]') or None
        dfab = _xpath_text(prod, './*[local-name()="rastro"][1]/*[local-name()="dFab"]')[:10] or None
        dval = _xpath_text(prod, './*[local-name()="rastro"][1]/*[local-name()="dVal"]')[:10] or None

        packs, size_per_pack, unit, price_per_pack = _extract_pack_info(xprod, ucom, qcom, vuncom, vprod)
        items.append(
            ExtractedPurchaseItem(
                name=xprod[:160],
                item_type_hint=_guess_item_type_from_nfe(xprod, ncm),
                packs=packs,
                size_per_pack=size_per_pack,
                unit=unit or None,
                price_per_pack=price_per_pack,
                total_price=vprod,
                batch=batch,
                manufacture_date=dfab,
                expiration_date=dval,
            )
        )

    # Pagamento: duplicatas (<cobr>/<dup>) ou <pag>/<detPag>
    dups = inf.xpath('.//*[local-name()="cobr"]/*[local-name()="dup"]')
    payment: ExtractedPurchasePayment | None = None
    if dups:
        due_dates = sorted(
            d for d in (_xpath_text(dup, './*[local-name()="dVenc"]')[:10] for dup in dups) if d
        )
        first_due = due_dates[0] if due_dates else None
        payment = ExtractedPurchasePayment(
            mode="prazo",
            method="Boleto",
            installments_count=min(24, len(dups)),
            first_due_date=first_due,
        )
    else:
        tpag = _xpath_text(inf, './/*[local-name()="pag"]/*[local-name()="detPag"][1]/*[local-name()="tPag"]')
        tpag_map = {
            "01": ("vista", "Dinheiro"),
            "02": ("vista", "Cheque"),
            "03": ("cartao", "Cartão de crédito"),
            "04": ("vista", "Transferência"),
            "15": ("prazo", "Boleto"),
            "17": ("vista", "PIX"),
            "18": ("vista", "Transferência"),
        }
        if tpag in tpag_map:
            pmode, pmethod = tpag_map[tpag]
            payment = ExtractedPurchasePayment(mode=pmode, method=pmethod)

    metadata = {
        "access_key": (inf.get("Id") or "").removeprefix("NFe"),
        "invoice_number": invoice_number[:32] or None,
        "invoice_series": invoice_series[:16] or None,
        "issuer_name": issuer_name[:180] or None,
        "issuer_document": issuer_doc[:20] or None,
        "issue_date": issue_date_obj,
        "total_amount": round(total_vnf, 2) if total_vnf is not None else None,
    }
    extracted = ExtractedPurchaseNote(
        is_purchase_document=True,
        overall_confidence="high",
        supplier=issuer_name[:160] or None,
        invoice_number=invoice_number[:40] or None,
        purchase_date=issue_iso or None,
        notes=None,
        freight_total=extras if extras else None,
        payment=payment,
        items=items,
        warnings=[],
    )
    return metadata, extracted


# ------------------------------------------------------------------ Orquestrador local-first + auditoria

def _record_lookup_log(
    db: Session,
    *,
    access_key: str,
    document_id: int | None,
    organization_id: int | None,
    farm_id: int | None,
    user_id: int | None,
    source: str,
    outcome: str,
    provider_status: str | None,
    cost_brl: float,
    saved_brl: float,
    duration_ms: int,
    error_message: str | None = None,
) -> None:
    try:
        db.add(
            CentralNfeLookupLog(
                access_key=access_key[:44],
                document_id=document_id,
                organization_id=organization_id,
                farm_id=farm_id,
                user_id=user_id,
                source=source,
                outcome=outcome,
                provider_status=(provider_status or "")[:32] or None,
                cost_brl=round(float(cost_brl or 0), 4),
                saved_brl=round(float(saved_brl or 0), 4),
                duration_ms=max(0, int(duration_ms)),
                error_message=(error_message or "")[:255] or None,
            )
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("Falha ao gravar log de consulta ao repositório central de NF-e")


def lookup_nfe_by_access_key(
    db: Session,
    raw_access_key: str,
    *,
    organization_id: int | None = None,
    farm_id: int | None = None,
    user_id: int | None = None,
    settings: Settings | None = None,
) -> NfeLookupOutcome:
    """Consulta local-first no repositório central de NF-e; se ausente, busca no MeuDanfe e persiste."""
    cfg = settings or get_settings()
    unit_cost = round(float(cfg.meudanfe_unit_cost_brl or 0.03), 4)
    started = time.perf_counter()

    access_key = normalize_and_validate_access_key(raw_access_key)

    def _serve_local(doc: CentralNfeDocument) -> NfeLookupOutcome:
        meta, extracted = parse_nfe_xml(doc.raw_xml)
        if meta["access_key"] != access_key:
            raise MeuDanfeError("A nota retornada não corresponde à chave.", provider_status="KEY_MISMATCH")
        doc.hit_count = CentralNfeDocument.hit_count + 1
        doc.last_accessed_at = datetime.now(timezone.utc)
        db.add(doc)
        db.commit()
        elapsed = int((time.perf_counter() - started) * 1000)
        _record_lookup_log(
            db,
            access_key=access_key,
            document_id=doc.id,
            organization_id=organization_id,
            farm_id=farm_id,
            user_id=user_id,
            source="local_cache",
            outcome="success",
            provider_status="CACHE_HIT",
            cost_brl=0.0,
            saved_brl=unit_cost,
            duration_ms=elapsed,
        )
        return NfeLookupOutcome(
            document=doc,
            source="local_cache",
            extracted=extracted,
            cost_brl=0.0,
            saved_brl=unit_cost,
            duration_ms=elapsed,
        )

    # 1) Caminho rápido sem lock: já existe no repositório central?
    existing = db.query(CentralNfeDocument).filter(CentralNfeDocument.access_key == access_key).first()
    if existing is not None:
        return _serve_local(existing)

    # O limite por hora vale só para buscas externas: notas já guardadas não contam.
    scope_key = f"org:{organization_id or 0}:user:{user_id or 0}"
    try:
        _check_user_rate_limit(scope_key, int(cfg.meudanfe_rate_limit_per_hour or 60))
    except MeuDanfeError as exc:
        elapsed = int((time.perf_counter() - started) * 1000)
        _record_lookup_log(
            db,
            access_key=access_key,
            document_id=None,
            organization_id=organization_id,
            farm_id=farm_id,
            user_id=user_id,
            source="rejected",
            outcome=exc.outcome,
            provider_status=exc.provider_status,
            cost_brl=0.0,
            saved_brl=0.0,
            duration_ms=elapsed,
            error_message=str(exc),
        )
        raise

    # 2) Single-flight por chave: serializa chamadas concorrentes para a mesma chave
    db.commit()
    lock = _get_key_lock(access_key)
    with lock, try_work_lock(db, f"nfe-key:{access_key}") as claimed:
        if not claimed:
            raise MeuDanfeError(
                "A consulta da nota ainda está em andamento. Tente novamente em instantes.",
                status_code=202, outcome="pending", provider_status="IN_PROGRESS",
            )
        # Re-consulta após adquirir o lock (outra thread pode ter acabado de gravar!)
        existing = db.query(CentralNfeDocument).filter(CentralNfeDocument.access_key == access_key).first()
        if existing is not None:
            return _serve_local(existing)

        previous_pending = _previous_pending_or_raise(db, access_key)
        db.commit()
        try:
            extra = {"previous_pending": previous_pending} if previous_pending else {}
            fetched = fetch_nfe_from_meudanfe(access_key, settings=cfg, **extra)
            raw_xml = fetched["raw_xml"]
            meta, extracted = parse_nfe_xml(raw_xml)
            if meta["access_key"] != access_key:
                raise MeuDanfeError("A nota retornada não corresponde à chave.", provider_status="KEY_MISMATCH")
        except MeuDanfeError as exc:
            elapsed = int((time.perf_counter() - started) * 1000)
            _record_lookup_log(
                db,
                access_key=access_key,
                document_id=None,
                organization_id=organization_id,
                farm_id=farm_id,
                user_id=user_id,
                source="meudanfe_api" if exc.outcome != "disabled" else "rejected",
                outcome=exc.outcome,
                provider_status=exc.provider_status,
                cost_brl=0.0,
                saved_brl=0.0,
                duration_ms=elapsed,
                error_message=str(exc),
            )
            raise

        xml_bytes = raw_xml.encode("utf-8")
        now_utc = datetime.now(timezone.utc)
        doc = CentralNfeDocument(
            access_key=access_key,
            document_type=fetched["document_type"],
            source_provider="meudanfe",
            response_format=fetched["response_format"],
            raw_xml=raw_xml,
            raw_api_response_json=json.dumps(fetched["xml_payload"], ensure_ascii=False),
            add_api_response_json=json.dumps(fetched["add_payload"], ensure_ascii=False),
            xml_sha256=hashlib.sha256(xml_bytes).hexdigest(),
            xml_size_bytes=len(xml_bytes),
            invoice_number=meta["invoice_number"],
            invoice_series=meta["invoice_series"],
            issuer_name=meta["issuer_name"],
            issuer_document=meta["issuer_document"],
            issue_date=meta["issue_date"],
            total_amount=meta["total_amount"],
            fetch_cost_brl=unit_cost,
            hit_count=0,
            fetched_at=now_utc,
            last_accessed_at=now_utc,
        )
        try:
            db.add(doc)
            db.commit()
            db.refresh(doc)
        except IntegrityError:
            # Concorrência entre workers: outro processo inseriu exatamente a mesma chave
            db.rollback()
            existing = db.query(CentralNfeDocument).filter(CentralNfeDocument.access_key == access_key).first()
            if existing is not None:
                return _serve_local(existing)
            raise

        elapsed = int((time.perf_counter() - started) * 1000)
        _record_lookup_log(
            db,
            access_key=access_key,
            document_id=doc.id,
            organization_id=organization_id,
            farm_id=farm_id,
            user_id=user_id,
            source="meudanfe_api",
            outcome="success",
            provider_status="OK",
            cost_brl=unit_cost,
            saved_brl=0.0,
            duration_ms=elapsed,
        )
        return NfeLookupOutcome(
            document=doc,
            source="meudanfe_api",
            extracted=extracted,
            cost_brl=unit_cost,
            saved_brl=0.0,
            duration_ms=elapsed,
        )


# ------------------------------------------------------------------ Indicadores para o painel administrativo

def _format_bytes(size: int) -> str:
    n = max(0, int(size or 0))
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB".replace(".", ",")
    return f"{n / (1024 * 1024):.2f} MB".replace(".", ",")


def _attachment_metrics(db: Session, cutoff: datetime | None) -> dict:
    metric = PurchaseNoteReadMetric
    query = db.query(
        metric.mechanism, func.count(), func.avg(metric.duration_ms),
        func.sum(case((metric.outcome.in_(("found", "success")), 1), else_=0)),
        func.sum(case((metric.outcome == "pending", 1), else_=0)),
        func.sum(metric.cost_usd), func.sum(metric.avoided_ai),
        func.avg(case((metric.outcome == "success", metric.cost_usd), else_=None)),
    )
    if cutoff is not None:
        query = query.filter(metric.created_at >= cutoff)
    rows = {}
    for mechanism, attempts, duration, success, pending, cost, avoided, avg_success_cost in query.group_by(metric.mechanism):
        rows[mechanism] = {
            "attempts": attempts, "duration": round(float(duration or 0)),
            "success": success, "pending": pending, "cost": float(cost or 0),
            "avoided": avoided, "avg_success_cost": float(avg_success_cost or 0),
        }
    labels = {
        "pdf_text": "Texto do PDF",
        "barcode": "Código de barras",
        "ocr": "OCR local",
        "local_scan": "Falhas do leitor local",
        "attachment_local_cache": "Repositório interno",
        "attachment_meudanfe_api": "MeuDanfe",
        "ai": "Leitura integral com IA",
        "read_cache": "Reuso de leitura do anexo",
    }
    ai = rows.get("ai", {})
    avoided = sum(row["avoided"] for row in rows.values())
    average_ai_cost = ai.get("avg_success_cost", 0)
    return {
        "rows": [{"label": label, **rows.get(key, {"attempts": 0, "duration": 0, "success": 0})}
                 for key, label in labels.items()],
        "attachments": rows.get("attachment", {}).get("attempts", 0),
        "pending": rows.get("attachment", {}).get("pending", 0),
        "cost_usd": ai.get("cost", 0),
        "avoided_ai": avoided,
        "saved_usd": avoided * average_ai_cost if average_ai_cost else None,
    }


def build_nfe_repository_admin_metrics(
    db: Session,
    *,
    period: str = "30d",
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Consolida indicadores do repositório central de NF-e para o painel do Super Admin."""
    cfg = settings or get_settings()
    now_utc = datetime.now(timezone.utc)
    cutoff: datetime | None = None
    if period == "7d":
        cutoff = now_utc - timedelta(days=7)
    elif period == "30d":
        cutoff = now_utc - timedelta(days=30)
    else:
        period = "all"

    doc_count, storage_bytes, total_hits = db.query(
        func.count(CentralNfeDocument.id),
        func.coalesce(func.sum(CentralNfeDocument.xml_size_bytes), 0),
        func.coalesce(func.sum(CentralNfeDocument.hit_count), 0),
    ).one()

    log_q = db.query(CentralNfeLookupLog)
    if cutoff is not None:
        log_q = log_q.filter(CentralNfeLookupLog.created_at >= cutoff)

    log = CentralNfeLookupLog
    total_lookups, local_success, external_success, failed_count, total_cost, total_saved = log_q.with_entities(
        func.count(),
        func.sum(case(((log.source == "local_cache") & (log.outcome == "success"), 1), else_=0)),
        func.sum(case(((log.source == "meudanfe_api") & (log.outcome == "success"), 1), else_=0)),
        func.sum(case((log.outcome.not_in(("success", "pending")), 1), else_=0)),
        func.sum(log.cost_brl), func.sum(log.saved_brl),
    ).one()
    local_success, external_success, failed_count = local_success or 0, external_success or 0, failed_count or 0
    total_effective = local_success + external_success
    hit_rate_pct = round((local_success / total_effective) * 100, 1) if total_effective else 0.0

    total_cost = round(float(total_cost or 0), 2)
    total_saved = round(float(total_saved or 0), 2)
    would_cost = round(total_cost + total_saved, 2)

    recent_docs = (
        db.query(CentralNfeDocument)
        .order_by(CentralNfeDocument.fetched_at.desc(), CentralNfeDocument.id.desc())
        .limit(25)
        .all()
    )

    return {
        "period": period,
        "enabled": bool(cfg.meudanfe_enabled),
        "api_key_configured": bool((cfg.meudanfe_api_key or "").strip()),
        "unit_cost_brl": round(float(cfg.meudanfe_unit_cost_brl or 0.03), 4),
        "documents_total": int(doc_count or 0),
        "storage_bytes": int(storage_bytes or 0),
        "storage_label": _format_bytes(int(storage_bytes or 0)),
        "all_time_hits": int(total_hits or 0),
        "local_lookups": local_success,
        "external_lookups": external_success,
        "failed_lookups": failed_count,
        "total_lookups": total_lookups,
        "hit_rate_pct": hit_rate_pct,
        "external_pct": round(100.0 - hit_rate_pct, 1) if total_effective else 0.0,
        "total_cost_brl": total_cost,
        "total_saved_brl": total_saved,
        "would_cost_brl": would_cost,
        "recent_lookups": log_q.order_by(log.created_at.desc(), log.id.desc()).limit(30).all(),
        "recent_documents": recent_docs,
        "attachment_reads": _attachment_metrics(db, cutoff),
    }
