"""Consulta de Embargos do IBAMA por CPF/CNPJ (2 modalidades):

1. **Triagem gratuita (`query_ibama_embargos_free`):**
   - Consulta direta na base pública oficial do IBAMA (PAMGIA `adm_embargos_ibama_a` via `cpf_cnpj_embargado`).
   - Custo R$ 0,00, 0 créditos, resposta em < 0,5 s. Consulta indicativa (não substitui certidão oficial).

2. **Emissão de CNE Oficial em PDF (`emit_ibama_cne`):**
   - Via API Infosimples (`POST /api/v2/consultas/ibama/certidao-embargos`) com download automático do PDF oficial (`site_receipts`).
   - Contabilizada em **créditos pré-pagos da carteira da ASTEC** (`sisgeo_credits`), com reserva/débito atômico,
     estorno automático em falhas não cobráveis, cache persistente (`ibama_cne_consultations`) de custo zero em
     reconsultas, HMAC-SHA256 para hash do documento, LGPD obrigatória e lock distribuído PostgreSQL.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import struct
import threading
import time
import zlib
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import httpx
from sqlalchemy import select, text
from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.models.ibama_cne import IbamaCneConsultation
from app.services import caf_lookup, sisgeo_credits

logger = logging.getLogger(__name__)

PAMGIA_EMBARGOS_URL = "https://pamgia.ibama.gov.br/server/rest/services/01_Publicacoes_Bases/adm_embargos_ibama_a/FeatureServer/0/query"
IBAMA_CNE_PORTAL_URL = "https://servicos.ibama.gov.br/ctf/publico/areasembargadas/ConsultaPublicaAreasEmbargadas.php"
INFOSIMPLES_IBAMA_CNE_URL = "https://api.infosimples.com/api/v2/consultas/ibama/certidao-embargos"
INFOSIMPLES_IBAMA_CNE_SERVICE = "ibama/certidao-embargos"
IBAMA_FREE_SOURCE = "IBAMA / PAMGIA (base pública oficial · consulta indicativa)"
IBAMA_CNE_SOURCE = "IBAMA — Certidão Negativa de Embargos (Nada Consta · via Infosimples)"
IBAMA_CNE_MANUAL_SOURCE = "IBAMA — Certidão de Embargos (PDF anexado manualmente · 0 créditos)"
MAX_MANUAL_CNE_PDF_BYTES = 10 * 1024 * 1024

_CNE_STATUS_TTL_S = 300.0
_CNE_STATUS_LOCK = threading.Lock()
_CNE_STATUS_CACHE: tuple[float, dict[str, Any]] | None = None

_INFLIGHT_GUARD = threading.Lock()
_INFLIGHT_LOCKS: dict[tuple[int, str], threading.Lock] = {}


class IbamaCneError(Exception):
    def __init__(self, message: str, *, status_code: int = 422, code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.retryable = retryable


def _now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def clean_doc(raw: Any) -> str:
    return re.sub(r"\D+", "", str(raw or ""))


def validate_cpf_or_cnpj(raw: Any) -> tuple[str, str]:
    """Valida CPF (11 dígitos) ou CNPJ (14 dígitos) com dígitos verificadores. Retorna `(digits, 'cpf'|'cnpj')`."""
    digits = clean_doc(raw)
    if len(digits) == 11:
        if len(set(digits)) == 1:
            raise IbamaCneError("CPF inválido. Confira os dígitos.", status_code=422)
        for pos in (9, 10):
            total = sum(int(digits[i]) * (pos + 1 - i) for i in range(pos))
            exp = (total * 10) % 11
            if exp == 10:
                exp = 0
            if int(digits[pos]) != exp:
                raise IbamaCneError("CPF inválido. Confira os dígitos.", status_code=422)
        return digits, "cpf"
    if len(digits) == 14:
        if len(set(digits)) == 1:
            raise IbamaCneError("CNPJ inválido. Confira os dígitos.", status_code=422)
        w1 = (5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
        w2 = (6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
        for pos, weights in ((12, w1), (13, w2)):
            rem = sum(int(digits[i]) * weights[i] for i in range(pos)) % 11
            exp = 0 if rem < 2 else 11 - rem
            if int(digits[pos]) != exp:
                raise IbamaCneError("CNPJ inválido. Confira os dígitos.", status_code=422)
        return digits, "cnpj"
    raise IbamaCneError("Informe um CPF (11 dígitos) ou CNPJ (14 dígitos) válido.", status_code=422)


def mask_doc(raw: Any) -> str:
    d = clean_doc(raw)
    if len(d) == 11:
        return f"***.{d[3:6]}.{d[6:9]}-**"
    if len(d) == 14:
        return f"**.{d[2:5]}.{d[5:8]}/{d[8:12]}-**"
    return ""


def hash_doc(doc_digits: str, *, settings: Any | None = None) -> str:
    key = caf_lookup._hmac_key(settings)
    msg = f"sisgeo:ibama:doc:v1:{doc_digits}".encode("ascii")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()


def is_cne_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    return bool(getattr(s, "infosimples_ibama_cne_enabled", False) and (getattr(s, "infosimples_api_token", None) or "").strip())


def cne_credit_cost(settings: Any | None = None) -> int:
    s = settings or get_settings()
    return max(1, int(getattr(s, "infosimples_ibama_cne_credit_cost", 1) or 1))


def clear_cne_status_cache() -> None:
    global _CNE_STATUS_CACHE
    with _CNE_STATUS_LOCK:
        _CNE_STATUS_CACHE = None


def _format_epoch_ms(val: Any) -> str:
    try:
        ms = int(val)
        if ms <= 0:
            return ""
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%d/%m/%Y")
    except (TypeError, ValueError, OSError):
        return str(val or "").strip()


# --------------------------------------------------------------------------- Forma 1: Triagem gratuita (PAMGIA IBAMA)

def query_ibama_embargos_free(
    document: Any,
    *,
    client: httpx.Client | None = None,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    """Triagem gratuita de embargos do IBAMA por CPF ou CNPJ direto no PAMGIA (custo R$ 0,00 / 0 créditos)."""
    digits, doc_type = validate_cpf_or_cnpj(document)
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(timeout_s, connect=6.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    try:
        # `digits` é estritamente numérico (validado acima), imune a SQL injection
        resp = http.get(
            PAMGIA_EMBARGOS_URL,
            params={
                "where": f"cpf_cnpj_embargado='{digits}'",
                "outFields": "num_tad,serie_tad,dat_embargo,nome_imovel,municipio,uf,qtd_area_embargada,des_tad",
                "returnGeometry": "false",
                "resultRecordCount": "50",
                "f": "json",
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        if "error" in payload:
            raise IbamaCneError("O servidor público do IBAMA retornou erro na triagem.", status_code=503, retryable=True)
    except IbamaCneError:
        raise
    except Exception as exc:
        logger.warning("Triagem gratuita PAMGIA IBAMA indisponível (%s): %s", mask_doc(digits), type(exc).__name__)
        raise IbamaCneError(
            "O servidor público do IBAMA (PAMGIA) não respondeu agora. Tente novamente em alguns minutos.",
            status_code=503,
            retryable=True,
        ) from exc
    finally:
        if own:
            http.close()

    items = []
    for feat in payload.get("features") or []:
        a = feat.get("attributes") or {}
        try:
            area_ha = round(float(a.get("qtd_area_embargada") or 0.0), 2)
        except (TypeError, ValueError):
            area_ha = 0.0
        items.append({
            "num_tad": str(a.get("num_tad") or "").strip(),
            "serie_tad": str(a.get("serie_tad") or "").strip(),
            "dat_embargo": _format_epoch_ms(a.get("dat_embargo")),
            "nome_imovel": str(a.get("nome_imovel") or "").strip(),
            "municipio": str(a.get("municipio") or "").strip(),
            "uf": str(a.get("uf") or "").strip(),
            "area_embargada_ha": area_ha,
            "descricao": str(a.get("des_tad") or "").strip()[:240],
        })

    return {
        "status": "embargos_encontrados" if items else "nada_consta",
        "indicativo": True,
        "credits_used": 0,
        "doc_type": doc_type,
        "doc_masked": mask_doc(digits),
        "total": len(items),
        "embargos": items,
        "summary": (
            f"{len(items)} {'termo de embargo encontrado' if len(items) == 1 else 'termos de embargo encontrados'} na base pública do IBAMA."
            if items
            else "Nada consta na base pública de áreas embargadas do IBAMA (consulta indicativa)."
        ),
        "consulted_at": _now_utc().strftime("%d/%m/%Y %H:%M"),
        "source": IBAMA_FREE_SOURCE,
    }


# --------------------------------------------------------------------------- Forma 2: CNE oficial em PDF (créditos ASTEC)

def get_cne_service_status(
    *,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    global _CNE_STATUS_CACHE
    s = settings or get_settings()
    if not is_cne_configured(s):
        return {"configured": False, "available": False, "status": "desativado", "message": "Emissão de CNE oficial não ativada neste ambiente."}
    now_mono = time.monotonic()
    use_cache = client is None and settings is None
    if use_cache and not force_refresh:
        with _CNE_STATUS_LOCK:
            if _CNE_STATUS_CACHE is not None and _CNE_STATUS_CACHE[0] > now_mono:
                return dict(_CNE_STATUS_CACHE[1])
    token = (getattr(s, "infosimples_api_token", None) or "").strip()
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(10.0, connect=5.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    try:
        resp = http.post(caf_lookup.INFOSIMPLES_SERVICE_STATUS_URL, data={"token": token, "service": INFOSIMPLES_IBAMA_CNE_SERVICE})
        resp.raise_for_status()
        body = resp.json()
    except Exception:
        return {"configured": True, "available": True, "status": "desconhecido", "message": ""}
    finally:
        if own:
            http.close()

    data = body.get("data") if isinstance(body, dict) and isinstance(body.get("data"), dict) else {}
    if int(body.get("code") or 0) != 200 or not data:
        return {"configured": True, "available": True, "status": "desconhecido", "message": ""}
    paused = bool(data.get("paused"))
    sr = float(data["success_rate"]) if data.get("success_rate") is not None else None
    if paused or (sr is not None and sr <= 0.0):
        res = {"configured": True, "available": False, "status": "indisponivel", "message": "A emissão da CNE no IBAMA está temporariamente indisponível na origem."}
    elif sr is not None and sr < 0.5:
        res = {"configured": True, "available": True, "status": "instavel", "message": "A emissão da CNE no IBAMA está instável no momento."}
    else:
        res = {"configured": True, "available": True, "status": "disponivel", "message": ""}
    if use_cache:
        with _CNE_STATUS_LOCK:
            _CNE_STATUS_CACHE = (now_mono + _CNE_STATUS_TTL_S, dict(res))
    return res


def _org_clause(model: Any, org_id: int | None):
    return model.organization_id.is_(None) if org_id is None else model.organization_id == org_id


def _get_lock(org_id: int | None, doc_hash: str) -> threading.Lock:
    key = (int(org_id or 0), doc_hash)
    with _INFLIGHT_GUARD:
        lock = _INFLIGHT_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _INFLIGHT_LOCKS[key] = lock
        return lock


def _lock_doc_pg(db: Session, org_id: int | None, doc_hash: str) -> None:
    bind = db.get_bind()
    if getattr(getattr(bind, "dialect", None), "name", "") != "postgresql":
        return
    org_key = str(org_id if org_id is not None else "global")
    digest = hashlib.sha256(f"sisgeo:ibama_cne:lock:{org_key}:{doc_hash}".encode("utf-8")).digest()
    db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": struct.unpack(">q", digest[:8])[0]})


def _format_row(row: IbamaCneConsultation, *, from_cache: bool, balance: int | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "status": row.status,
        "conseguiu_emitir": bool(row.conseguiu_emitir),
        "from_cache": from_cache,
        "doc_type": row.doc_type,
        "doc_masked": row.doc_masked,
        "numero_certidao": row.numero_certidao,
        "emissao_data": row.emissao_data,
        "validade_data": row.validade_data,
        "interessado": row.interessado,
        "mensagem": row.mensagem,
        "has_pdf": bool(row.receipt_filename),
        "manual_upload": bool((row.payload or {}).get("manual_upload")),
        "credits_charged": 0 if from_cache else int(row.credits_charged or 0),
        "consulted_at": row.consulted_at.strftime("%d/%m/%Y %H:%M") if row.consulted_at else "",
        "source": IBAMA_CNE_MANUAL_SOURCE if (row.payload or {}).get("manual_upload") else IBAMA_CNE_SOURCE,
    }
    if balance is not None:
        out["credits_balance"] = balance
    return out


def get_cached_cne_map(db: Session, org_id: int | None, docs: list[str], *, settings: Any | None = None) -> dict[str, dict[str, Any]]:
    clean_map = {hash_doc(d, settings=settings): d for d in (clean_doc(x) for x in docs) if len(d) in (11, 14)}
    if not clean_map:
        return {}
    now = _now_utc()
    rows = db.execute(
        select(IbamaCneConsultation).where(
            _org_clause(IbamaCneConsultation, org_id),
            IbamaCneConsultation.doc_hash.in_(list(clean_map.keys())),
            IbamaCneConsultation.expires_at > now,
        )
    ).scalars().all()
    return {clean_map[r.doc_hash]: _format_row(r, from_cache=True) for r in rows if r.doc_hash in clean_map}


def get_cached_cne_pdf(db: Session, org_id: int | None, document: Any, *, settings: Any | None = None) -> tuple[bytes, str, str] | None:
    d = clean_doc(document)
    if len(d) not in (11, 14):
        return None
    row = db.execute(
        select(IbamaCneConsultation)
        .options(undefer(IbamaCneConsultation.receipt_bytes))
        .where(_org_clause(IbamaCneConsultation, org_id), IbamaCneConsultation.doc_hash == hash_doc(d, settings=settings))
    ).scalar_one_or_none()
    if row is None or not row.receipt_bytes or not row.receipt_filename:
        return None
    return row.receipt_bytes, row.receipt_content_type or "application/pdf", row.receipt_filename


def _download_cne_receipt(http: httpx.Client, site_receipts: Any, numero: str) -> tuple[bytes | None, str, str]:
    if not isinstance(site_receipts, list) or not site_receipts:
        return None, "", ""
    url = str(site_receipts[0] or "").strip()
    parsed = urlsplit(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or not host or host in ("localhost", "127.0.0.1", "0.0.0.0", "::1"):
        return None, "", ""
    try:
        resp = http.get(url, timeout=20.0, follow_redirects=True)
        resp.raise_for_status()
        content = resp.content
        if not content or len(content) > caf_lookup.MAX_RECEIPT_BYTES:
            return None, "", ""
        ct_raw = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
        is_pdf = content.startswith(b"%PDF") or ct_raw == "application/pdf"
        ext = "pdf" if is_pdf else "html"
        slug = re.sub(r"[^A-Za-z0-9_-]+", "", numero)[:40] or "ibama"
        return content, ("application/pdf" if is_pdf else (ct_raw or "text/html"))[:80], f"cne_ibama_{slug}.{ext}"[:160]
    except Exception as exc:
        logger.warning("Não foi possível baixar o PDF da CNE IBAMA: %s", type(exc).__name__)
        return None, "", ""


def emit_ibama_cne(
    db: Session,
    *,
    organization_id: int | None,
    document: Any,
    consent_confirmed: bool,
    requested_by: str,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
    check_service_status: bool | None = None,
) -> dict[str, Any]:
    """Emite a CNE oficial do IBAMA (PDF) consumindo créditos pré-pagos da carteira da ASTEC."""
    s = settings or get_settings()
    digits, doc_type = validate_cpf_or_cnpj(document)
    if not consent_confirmed:
        raise IbamaCneError("Confirme a autorização do titular (LGPD) antes de emitir a CNE oficial.", status_code=422)
    if not is_cne_configured(s):
        raise IbamaCneError("A emissão automática de CNE oficial do IBAMA ainda não está ativada neste ambiente.", status_code=503)

    doc_h = hash_doc(digits, settings=s)
    doc_m = mask_doc(digits)
    cost = cne_credit_cost(s)
    lock = _get_lock(organization_id, doc_h)

    with lock:
        _lock_doc_pg(db, organization_id, doc_h)
        now = _now_utc()
        cached = db.execute(
            select(IbamaCneConsultation).where(
                _org_clause(IbamaCneConsultation, organization_id),
                IbamaCneConsultation.doc_hash == doc_h,
            )
        ).scalar_one_or_none()

        if cached is not None and cached.expires_at and cached.expires_at > now and not force_refresh:
            return _format_row(cached, from_cache=True, balance=sisgeo_credits.get_balance(db, organization_id))

        should_check = (client is None) if check_service_status is None else check_service_status
        if should_check:
            svc = get_cne_service_status(client=client, settings=s)
            if svc.get("status") == "indisponivel":
                raise IbamaCneError(svc.get("message") or "Emissão de CNE indisponível na origem.", status_code=503, retryable=True)

        # Reserva/debita atomicamente o crédito ANTES da chamada paga (evita corrida entre instâncias).
        try:
            new_balance = sisgeo_credits.consume_credits(
                db,
                organization_id,
                cost,
                service="ibama_cne",
                reference_id=doc_h[:16],
                description=f"Emissão CNE IBAMA ({doc_type.upper()} {doc_m})",
                actor_email=requested_by,
            )
        except sisgeo_credits.InsufficientCreditsError as exc:
            raise IbamaCneError(exc.message, status_code=402) from exc

        token = (getattr(s, "infosimples_api_token", None) or "").strip()
        timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
        own = client is None
        http = client or httpx.Client(timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
        receipt_bytes: bytes | None = None
        receipt_ct = ""
        receipt_name = ""
        try:
            form_data = {"token": token, "timeout": str(timeout_s), doc_type: digits}
            resp = http.post(INFOSIMPLES_IBAMA_CNE_URL, data=form_data)
            if resp.status_code in (401, 402, 403):
                sisgeo_credits.refund_credits(db, organization_id, cost, service="ibama_cne", reference_id=doc_h[:16], actor_email=requested_by)
                msg = "Integração CNE sem saldo no provedor." if resp.status_code == 402 else "Credencial da integração CNE recusada."
                raise IbamaCneError(msg, status_code=503)
            resp.raise_for_status()
            body = resp.json()
            code = int(body.get("code") or 0)
            header = body.get("header") or {}
            billable = bool(header.get("billable"))
            price_brl = caf_lookup._parse_price(header)

            if code != 200:
                if not billable:
                    sisgeo_credits.refund_credits(
                        db, organization_id, cost, service="ibama_cne", reference_id=doc_h[:16],
                        description=f"Estorno automático CNE IBAMA (código {code} não cobrado)", actor_email=requested_by,
                    )
                err = caf_lookup._error_for_infosimples_code(code, str(body.get("code_message") or ""))
                raise IbamaCneError(err.message, status_code=err.status_code, code=code, retryable=err.retryable)

            first = body["data"][0] if isinstance(body.get("data"), list) and body["data"] else {}
            if not isinstance(first, dict):
                first = {}
            numero = str(first.get("numero") or "").strip()
            receipt_bytes, receipt_ct, receipt_name = _download_cne_receipt(http, body.get("site_receipts"), numero)
        except IbamaCneError:
            raise
        except Exception as exc:
            sisgeo_credits.refund_credits(
                db, organization_id, cost, service="ibama_cne", reference_id=doc_h[:16],
                description=f"Estorno automático CNE IBAMA ({type(exc).__name__})", actor_email=requested_by,
            )
            raise IbamaCneError("Não foi possível emitir a CNE do IBAMA agora. Seu crédito foi estornado.", status_code=502, retryable=True) from exc
        finally:
            if own:
                http.close()

        conseguiu = bool(first.get("conseguiu_emitir_certidao_negativa"))
        status = "negativa" if conseguiu else "positiva"
        cache_days = max(1, int(getattr(s, "infosimples_ibama_cne_cache_days", 15) or 15))
        expires_at = now + timedelta(days=cache_days)
        sanitized = {
            "conseguiu_emitir_certidao_negativa": conseguiu,
            "numero": numero,
            "emissao_data": str(first.get("emissao_data") or "").strip(),
            "validade_data": str(first.get("validade_data") or "").strip(),
            "interessado": str(first.get("interessado") or "").strip(),
            "mensagem": str(first.get("mensagem") or "").strip()[:400],
            "doc_masked": doc_m,
        }

        if cached is None:
            cached = IbamaCneConsultation(
                organization_id=organization_id,
                doc_hash=doc_h,
                doc_type=doc_type,
                doc_masked=doc_m,
                status=status,
                conseguiu_emitir=conseguiu,
                numero_certidao=numero[:80],
                emissao_data=sanitized["emissao_data"][:20],
                validade_data=sanitized["validade_data"][:20],
                interessado=sanitized["interessado"][:180],
                mensagem=sanitized["mensagem"],
                payload=sanitized,
                receipt_bytes=receipt_bytes,
                receipt_content_type=receipt_ct,
                receipt_filename=receipt_name,
                infosimples_code=200,
                credits_charged=cost,
                price_brl=price_brl,
                consent_confirmed=True,
                requested_by=(requested_by or "")[:255],
                consulted_at=now,
                expires_at=expires_at,
            )
            db.add(cached)
        else:
            cached.status = status
            cached.conseguiu_emitir = conseguiu
            cached.numero_certidao = numero[:80]
            cached.emissao_data = sanitized["emissao_data"][:20]
            cached.validade_data = sanitized["validade_data"][:20]
            cached.interessado = sanitized["interessado"][:180]
            cached.mensagem = sanitized["mensagem"]
            cached.payload = sanitized
            cached.receipt_bytes = receipt_bytes
            cached.receipt_content_type = receipt_ct
            cached.receipt_filename = receipt_name
            cached.infosimples_code = 200
            cached.credits_charged = cost
            cached.price_brl = price_brl
            cached.consent_confirmed = True
            cached.requested_by = (requested_by or "")[:255]
            cached.consulted_at = now
            cached.expires_at = expires_at

        db.commit()
        db.refresh(cached)
        return _format_row(cached, from_cache=False, balance=new_balance)


def _extract_cne_metadata_from_pdf(pdf_bytes: bytes) -> dict[str, str]:
    """Extrai metadados da CNE do IBAMA usando o motor `document_reader` (pyhanko/ToUnicode), com fallback zlib."""
    from app.services import document_reader

    meta: dict[str, str] = {}
    reading = document_reader.read_document(pdf_bytes, "ibama_cne")
    if reading:
        if reading.number:
            meta["numero_certidao"] = reading.number[:80]
        if reading.issued_on:
            meta["emissao_data"] = reading.issued_on.strftime("%d/%m/%Y")
        if reading.valid_until:
            meta["validade_data"] = reading.valid_until.strftime("%d/%m/%Y")
        if reading.extra.get("status"):
            meta["status"] = reading.extra["status"]
        if reading.extra.get("mensagem"):
            meta["mensagem"] = reading.extra["mensagem"]
        if meta.get("numero_certidao") or meta.get("mensagem") or meta.get("validade_data"):
            return meta

    chunks: list[str] = []
    extracted_txt = document_reader.pdf_text(pdf_bytes)
    if extracted_txt:
        chunks.append(extracted_txt)
    try:
        chunks.append(pdf_bytes.decode("latin-1", errors="ignore"))
        for m in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", pdf_bytes, flags=re.DOTALL):
            raw = m.group(1)
            try:
                chunks.append(zlib.decompress(raw).decode("latin-1", errors="ignore"))
            except Exception:
                continue
    except Exception:
        pass
    text_all = "\n".join(chunks)
    m_num = re.search(r"(?:N[uú]mero\s+da\s+Certid[aã]o|C[oó]digo\s+para\s+Consulta)\s*:\s*([A-Z0-9]{8,32})", text_all, flags=re.IGNORECASE)
    if m_num:
        meta["numero_certidao"] = m_num.group(1).strip().upper()[:80]
    m_emi = re.search(r"Emitid[oa]\s+em\s*:\s*(\d{2}/\d{2}/\d{4})", text_all, flags=re.IGNORECASE)
    if m_emi:
        meta["emissao_data"] = m_emi.group(1).strip()
    m_val = re.search(r"Validade\s+at[eé]\s*:\s*(\d{2}/\d{2}/\d{4})", text_all, flags=re.IGNORECASE)
    if m_val:
        meta["validade_data"] = m_val.group(1).strip()
    if re.search(r"NADA\s+CONSTA", text_all, flags=re.IGNORECASE):
        meta["status"] = "negativa"
        meta["mensagem"] = "NADA CONSTA NA LISTA DE EMBARGOS DO IBAMA"
    elif re.search(r"(?:CONSTAM?\s+EMBARGOS?|TERMO\s+DE\s+EMBARGO)", text_all, flags=re.IGNORECASE):
        meta["status"] = "positiva"
        meta["mensagem"] = "Constam embargos na certidão oficial do IBAMA."
    return meta


def save_manual_cne_pdf(
    db: Session,
    *,
    organization_id: int | None,
    document: Any,
    pdf_bytes: bytes,
    filename: str = "",
    requested_by: str = "",
    status: str = "",
    numero_certidao: str = "",
    emissao_data: str = "",
    validade_data: str = "",
    settings: Any | None = None,
) -> dict[str, Any]:
    """Armazena uma CNE oficial do IBAMA emitida manualmente no portal do órgão (custo R$ 0,00 / 0 créditos)."""
    s = settings or get_settings()
    digits, doc_type = validate_cpf_or_cnpj(document)
    if not pdf_bytes:
        raise IbamaCneError("Envie o arquivo PDF da CNE emitida no portal do IBAMA.", status_code=422)
    if len(pdf_bytes) > MAX_MANUAL_CNE_PDF_BYTES:
        raise IbamaCneError("O PDF da CNE ultrapassa o limite de 10 MB.", status_code=422)
    if not pdf_bytes.lstrip().startswith(b"%PDF"):
        raise IbamaCneError("Arquivo inválido. Envie o PDF original baixado do portal do IBAMA.", status_code=422)

    extracted = _extract_cne_metadata_from_pdf(pdf_bytes)
    now = _now_utc()
    final_status = (status or extracted.get("status") or "negativa").strip().lower()
    if final_status not in ("negativa", "positiva"):
        final_status = "negativa"
    conseguiu = final_status == "negativa"
    final_num = (numero_certidao or extracted.get("numero_certidao") or "").strip()[:80]
    final_emi = (emissao_data or extracted.get("emissao_data") or now.strftime("%d/%m/%Y")).strip()[:20]
    final_val = (validade_data or extracted.get("validade_data") or (now + timedelta(days=30)).strftime("%d/%m/%Y")).strip()[:20]
    final_msg = extracted.get("mensagem") or ("Certidão Negativa anexada manualmente (0 créditos)." if conseguiu else "Certidão com registros anexada manualmente.")

    slug = re.sub(r"[^A-Za-z0-9_-]+", "", final_num)[:40] or "manual"
    clean_fname = f"cne_ibama_{slug}.pdf"[:160]
    doc_h = hash_doc(digits, settings=s)
    doc_m = mask_doc(digits)
    expires_at = now + timedelta(days=30)

    payload = {
        "manual_upload": True,
        "original_filename": (filename or clean_fname)[:160],
        "numero": final_num,
        "emissao_data": final_emi,
        "validade_data": final_val,
        "mensagem": final_msg,
        "doc_masked": doc_m,
    }

    lock = _get_lock(organization_id, doc_h)
    with lock:
        _lock_doc_pg(db, organization_id, doc_h)
        row = db.execute(
            select(IbamaCneConsultation).where(
                _org_clause(IbamaCneConsultation, organization_id),
                IbamaCneConsultation.doc_hash == doc_h,
            )
        ).scalar_one_or_none()

        if row is None:
            row = IbamaCneConsultation(
                organization_id=organization_id,
                doc_hash=doc_h,
                doc_type=doc_type,
                doc_masked=doc_m,
                status=final_status,
                conseguiu_emitir=conseguiu,
                numero_certidao=final_num,
                emissao_data=final_emi,
                validade_data=final_val,
                interessado="",
                mensagem=final_msg[:400],
                payload=payload,
                receipt_bytes=pdf_bytes,
                receipt_content_type="application/pdf",
                receipt_filename=clean_fname,
                infosimples_code=0,
                credits_charged=0,
                price_brl="0.00",
                consent_confirmed=True,
                requested_by=(requested_by or "")[:255],
                consulted_at=now,
                expires_at=expires_at,
            )
            db.add(row)
        else:
            row.status = final_status
            row.conseguiu_emitir = conseguiu
            row.numero_certidao = final_num
            row.emissao_data = final_emi
            row.validade_data = final_val
            row.interessado = ""
            row.mensagem = final_msg[:400]
            row.payload = payload
            row.receipt_bytes = pdf_bytes
            row.receipt_content_type = "application/pdf"
            row.receipt_filename = clean_fname
            row.infosimples_code = 0
            row.credits_charged = 0
            row.price_brl = "0.00"
            row.consent_confirmed = True
            row.requested_by = (requested_by or "")[:255]
            row.consulted_at = now
            row.expires_at = expires_at

        db.commit()
        db.refresh(row)
        return _format_row(row, from_cache=False, balance=sisgeo_credits.get_balance(db, organization_id))
