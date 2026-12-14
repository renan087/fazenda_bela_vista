"""Certidão Negativa de Débitos Federais (RFB/PGFN — Pessoa Física / CPF) em 2 modalidades:

1. **Emissão gratuita assistida (`save_manual_cnd_cpf_pdf`):**
   - O técnico abre o portal oficial da Receita Federal (`servicos.receitafederal.gov.br/servico/certidoes/#/home/cpf`)
     com a janelinha flutuante PiP de cópia rápida e anexa o PDF oficial (0 créditos, validade 180 dias).

2. **Emissão automática em 1 clique (`emit_cnd_cpf`):**
   - Via API Infosimples (`POST /api/v2/consultas/receita-federal/pgfn/nova`) com `cpf` + `birthdate`,
     download automático do PDF oficial (`site_receipts`), contabilizada na carteira de créditos pré-pagos
     da ASTEC (`sisgeo_credits`), com cache persistente (0 créditos em reconsultas), estorno automático em
     falhas não cobráveis, HMAC-SHA256, LGPD e lock distribuído PostgreSQL.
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
from app.models.cnd_federal import CndFederalConsultation
from app.services import caf_lookup, sisgeo_credits

logger = logging.getLogger(__name__)

RFB_CND_CPF_PORTAL_URL = "https://servicos.receitafederal.gov.br/servico/certidoes/#/home/cpf"
INFOSIMPLES_CND_FEDERAL_URL = "https://api.infosimples.com/api/v2/consultas/receita-federal/pgfn/nova"
INFOSIMPLES_CND_FEDERAL_SERVICE = "receita-federal/pgfn/nova"
CND_CPF_SOURCE = "Receita Federal / PGFN — CND Federal (CPF · via Infosimples)"
CND_CPF_MANUAL_SOURCE = "Receita Federal / PGFN — CND Federal (PDF anexado manualmente · 0 créditos)"
MAX_MANUAL_CND_PDF_BYTES = 10 * 1024 * 1024

_CND_STATUS_TTL_S = 300.0
_CND_STATUS_LOCK = threading.Lock()
_CND_STATUS_CACHE: tuple[float, dict[str, Any]] | None = None

_INFLIGHT_GUARD = threading.Lock()
_INFLIGHT_LOCKS: dict[tuple[int, str], threading.Lock] = {}


class CndFederalError(Exception):
    def __init__(self, message: str, *, status_code: int = 422, code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.retryable = retryable


def _now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def clean_cpf(raw: Any) -> str:
    return re.sub(r"\D+", "", str(raw or ""))


def validate_cpf(raw: Any) -> str:
    digits = clean_cpf(raw)
    if len(digits) != 11 or len(set(digits)) == 1:
        raise CndFederalError("Informe um CPF válido (11 dígitos) para emitir a CND Pessoa Física.", status_code=422)
    for pos in (9, 10):
        total = sum(int(digits[i]) * (pos + 1 - i) for i in range(pos))
        exp = (total * 10) % 11
        if exp == 10:
            exp = 0
        if int(digits[pos]) != exp:
            raise CndFederalError("CPF inválido. Confira os dígitos.", status_code=422)
    return digits


def normalize_birthdate(raw: Any) -> str:
    """Aceita DD/MM/AAAA ou YYYY-MM-DD e devolve YYYY-MM-DD (padrão Infosimples v2)."""
    s = str(raw or "").strip()
    if not s:
        raise CndFederalError("Informe a data de nascimento do titular (exigida pela Receita Federal).", status_code=422)
    m_br = re.match(r"^(\d{2})/(\d{2})/(\d{4})$", s)
    if m_br:
        d, mo, y = int(m_br.group(1)), int(m_br.group(2)), int(m_br.group(3))
    else:
        m_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", s)
        if not m_iso:
            raise CndFederalError("Data de nascimento inválida. Use DD/MM/AAAA.", status_code=422)
        y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
    try:
        dt = datetime(y, mo, d)
    except ValueError as exc:
        raise CndFederalError("Data de nascimento inválida.", status_code=422) from exc
    if y < 1900 or dt > datetime.now():
        raise CndFederalError("Confira a data de nascimento informada.", status_code=422)
    return f"{y:04d}-{mo:02d}-{d:02d}"


def mask_cpf(raw: Any) -> str:
    d = clean_cpf(raw)
    return f"***.{d[3:6]}.{d[6:9]}-**" if len(d) == 11 else ""


def hash_cpf(cpf_digits: str, *, settings: Any | None = None) -> str:
    key = caf_lookup._hmac_key(settings)
    msg = f"sisgeo:cnd_federal:cpf:v1:{cpf_digits}".encode("ascii")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()


def is_cnd_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    return bool(getattr(s, "infosimples_cnd_federal_enabled", False) and (getattr(s, "infosimples_api_token", None) or "").strip())


def cnd_credit_cost(settings: Any | None = None) -> int:
    s = settings or get_settings()
    return max(1, int(getattr(s, "infosimples_cnd_federal_credit_cost", 1) or 1))


def clear_cnd_status_cache() -> None:
    global _CND_STATUS_CACHE
    with _CND_STATUS_LOCK:
        _CND_STATUS_CACHE = None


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
    digest = hashlib.sha256(f"sisgeo:cnd_cpf:lock:{org_id if org_id is not None else 'global'}:{doc_hash}".encode("utf-8")).digest()
    lock_id = struct.unpack(">q", digest[:8])[0]
    db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": lock_id})


def _format_row(row: CndFederalConsultation, *, from_cache: bool, balance: int | None = None) -> dict[str, Any]:
    manual = bool((row.payload or {}).get("manual_upload"))
    out: dict[str, Any] = {
        "status": row.status,
        "conseguiu_emitir": bool(row.conseguiu_emitir),
        "from_cache": from_cache,
        "manual_upload": manual,
        "doc_masked": row.doc_masked,
        "certidao_codigo": row.certidao_codigo,
        "emissao_data": row.emissao_data,
        "validade_data": row.validade_data,
        "situacao": row.situacao,
        "mensagem": row.mensagem,
        "has_pdf": bool(row.receipt_filename),
        "credits_charged": 0 if from_cache else int(row.credits_charged or 0),
        "consulted_at": row.consulted_at.strftime("%d/%m/%Y %H:%M") if row.consulted_at else "",
        "source": CND_CPF_MANUAL_SOURCE if manual else CND_CPF_SOURCE,
    }
    if balance is not None:
        out["credits_balance"] = balance
    return out


def get_cached_cnd_map(db: Session, org_id: int | None, docs: list[str], *, settings: Any | None = None) -> dict[str, dict[str, Any]]:
    clean_map = {hash_cpf(d, settings=settings): d for d in (clean_cpf(x) for x in docs) if len(d) == 11}
    if not clean_map:
        return {}
    now = _now_utc()
    rows = db.execute(
        select(CndFederalConsultation).where(
            _org_clause(CndFederalConsultation, org_id),
            CndFederalConsultation.doc_hash.in_(list(clean_map.keys())),
            CndFederalConsultation.expires_at > now,
        )
    ).scalars().all()
    return {clean_map[r.doc_hash]: _format_row(r, from_cache=True) for r in rows if r.doc_hash in clean_map}


def get_cached_cnd_pdf(db: Session, org_id: int | None, cpf: Any, *, settings: Any | None = None) -> tuple[bytes, str, str] | None:
    d = clean_cpf(cpf)
    if len(d) != 11:
        return None
    row = db.execute(
        select(CndFederalConsultation)
        .options(undefer(CndFederalConsultation.receipt_bytes))
        .where(_org_clause(CndFederalConsultation, org_id), CndFederalConsultation.doc_hash == hash_cpf(d, settings=settings))
    ).scalar_one_or_none()
    if row is None or not row.receipt_bytes or not row.receipt_filename:
        return None
    return row.receipt_bytes, row.receipt_content_type or "application/pdf", row.receipt_filename


def get_cnd_service_status(
    *,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    global _CND_STATUS_CACHE
    s = settings or get_settings()
    if not is_cnd_configured(s):
        return {"configured": False, "available": False, "status": "desativado", "message": "Emissão automática da CND Federal não ativada neste ambiente."}
    now_mono = time.monotonic()
    use_cache = client is None and settings is None
    if use_cache and not force_refresh:
        with _CND_STATUS_LOCK:
            if _CND_STATUS_CACHE is not None and _CND_STATUS_CACHE[0] > now_mono:
                return dict(_CND_STATUS_CACHE[1])
    token = (getattr(s, "infosimples_api_token", None) or "").strip()
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(10.0, connect=5.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    try:
        resp = http.post(caf_lookup.INFOSIMPLES_SERVICE_STATUS_URL, data={"token": token, "service": INFOSIMPLES_CND_FEDERAL_SERVICE})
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
        res = {"configured": True, "available": False, "status": "indisponivel", "message": "A emissão automática da CND Federal está temporariamente indisponível na origem."}
    elif sr is not None and sr < 0.5:
        res = {"configured": True, "available": True, "status": "instavel", "message": "A emissão da CND Federal está instável no momento."}
    else:
        res = {"configured": True, "available": True, "status": "disponivel", "message": ""}
    if use_cache:
        with _CND_STATUS_LOCK:
            _CND_STATUS_CACHE = (now_mono + _CND_STATUS_TTL_S, dict(res))
    return res


def _download_cnd_receipt(http: httpx.Client, site_receipts: Any, codigo: str) -> tuple[bytes | None, str, str]:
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
        slug = re.sub(r"[^A-Za-z0-9_-]+", "", codigo)[:40] or "rfb"
        return content, ("application/pdf" if is_pdf else (ct_raw or "text/html"))[:80], f"cnd_federal_{slug}.{ext}"[:160]
    except Exception as exc:
        logger.warning("Não foi possível baixar o PDF da CND Federal: %s", type(exc).__name__)
        return None, "", ""


def emit_cnd_cpf(
    db: Session,
    *,
    organization_id: int | None,
    cpf: Any,
    birthdate: Any,
    consent_confirmed: bool,
    requested_by: str,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
    check_service_status: bool | None = None,
) -> dict[str, Any]:
    """Emite a CND Federal (CPF) via Infosimples consumindo créditos pré-pagos da carteira ASTEC."""
    s = settings or get_settings()
    digits = validate_cpf(cpf)
    birth_iso = normalize_birthdate(birthdate)
    if not consent_confirmed:
        raise CndFederalError("Confirme a autorização do titular (LGPD) antes de emitir a CND Federal.", status_code=422)
    if not is_cnd_configured(s):
        raise CndFederalError("A emissão automática da CND Federal ainda não está ativada neste ambiente.", status_code=503)

    doc_h = hash_cpf(digits, settings=s)
    doc_m = mask_cpf(digits)
    cost = cnd_credit_cost(s)
    lock = _get_lock(organization_id, doc_h)

    with lock:
        _lock_doc_pg(db, organization_id, doc_h)
        now = _now_utc()
        cached = db.execute(
            select(CndFederalConsultation).where(
                _org_clause(CndFederalConsultation, organization_id),
                CndFederalConsultation.doc_hash == doc_h,
            )
        ).scalar_one_or_none()

        if cached is not None and cached.expires_at and cached.expires_at > now and not force_refresh:
            return _format_row(cached, from_cache=True, balance=sisgeo_credits.get_balance(db, organization_id))

        should_check = (client is None) if check_service_status is None else check_service_status
        if should_check:
            svc = get_cnd_service_status(client=client, settings=s)
            if svc.get("status") == "indisponivel":
                raise CndFederalError(svc.get("message") or "Emissão de CND Federal indisponível na origem.", status_code=503, retryable=True)

        try:
            new_balance = sisgeo_credits.consume_credits(
                db,
                organization_id,
                cost,
                service="cnd_federal_cpf",
                reference_id=doc_h[:16],
                description=f"Emissão CND Federal PF (CPF {doc_m})",
                actor_email=requested_by,
            )
        except sisgeo_credits.InsufficientCreditsError as exc:
            raise CndFederalError(exc.message, status_code=402) from exc

        token = (getattr(s, "infosimples_api_token", None) or "").strip()
        timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
        own = client is None
        http = client or httpx.Client(timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
        receipt_bytes: bytes | None = None
        receipt_ct = ""
        receipt_name = ""
        try:
            form_data = {"token": token, "timeout": str(timeout_s), "cpf": digits, "birthdate": birth_iso}
            resp = http.post(INFOSIMPLES_CND_FEDERAL_URL, data=form_data)
            if resp.status_code in (401, 402, 403):
                sisgeo_credits.refund_credits(db, organization_id, cost, service="cnd_federal_cpf", reference_id=doc_h[:16], actor_email=requested_by)
                msg = "Integração CND sem saldo no provedor." if resp.status_code == 402 else "Credencial da integração CND recusada."
                raise CndFederalError(msg, status_code=503)
            resp.raise_for_status()
            body = resp.json()
            code = int(body.get("code") or 0)
            header = body.get("header") or {}
            billable = bool(header.get("billable"))
            price_brl = caf_lookup._parse_price(header)

            if code != 200:
                if not billable:
                    sisgeo_credits.refund_credits(
                        db, organization_id, cost, service="cnd_federal_cpf", reference_id=doc_h[:16],
                        description=f"Estorno automático CND Federal (código {code} não cobrado)", actor_email=requested_by,
                    )
                err = caf_lookup._error_for_infosimples_code(code, str(body.get("code_message") or ""))
                raise CndFederalError(err.message, status_code=err.status_code, code=code, retryable=err.retryable)

            first = body["data"][0] if isinstance(body.get("data"), list) and body["data"] else {}
            if not isinstance(first, dict):
                first = {}
            codigo = str(first.get("certidao_codigo") or "").strip()
            receipt_bytes, receipt_ct, receipt_name = _download_cnd_receipt(http, body.get("site_receipts"), codigo)
        except CndFederalError:
            raise
        except Exception as exc:
            sisgeo_credits.refund_credits(
                db, organization_id, cost, service="cnd_federal_cpf", reference_id=doc_h[:16],
                description=f"Estorno automático CND Federal ({type(exc).__name__})", actor_email=requested_by,
            )
            raise CndFederalError("Não foi possível emitir a CND Federal agora. Seu crédito foi estornado.", status_code=502, retryable=True) from exc
        finally:
            if own:
                http.close()

        situacao = str(first.get("situacao") or "").strip()
        conseguiu = bool(first.get("conseguiu_emitir_certidao_negativa")) or ("negativa" in situacao.lower())
        if "positiva com efeitos" in situacao.lower():
            status = "positiva_com_efeitos"
        elif conseguiu:
            status = "negativa"
        else:
            status = "positiva"
        emissao = str(first.get("emissao_data") or "").strip()[:20]
        validade = str(first.get("validade_data") or first.get("validade") or "").strip()[:20]
        mensagem = str(first.get("mensagem") or first.get("observacoes") or situacao or "").strip()[:400]
        cache_days = max(1, int(getattr(s, "infosimples_cnd_federal_cache_days", 30) or 30))
        expires_at = now + timedelta(days=cache_days)
        sanitized = {
            "conseguiu_emitir": conseguiu,
            "certidao_codigo": codigo,
            "emissao_data": emissao,
            "validade_data": validade,
            "situacao": situacao,
            "mensagem": mensagem,
            "doc_masked": doc_m,
        }

        if cached is None:
            cached = CndFederalConsultation(
                organization_id=organization_id,
                doc_hash=doc_h,
                doc_masked=doc_m,
                status=status,
                conseguiu_emitir=conseguiu,
                certidao_codigo=codigo[:80],
                emissao_data=emissao,
                validade_data=validade,
                situacao=situacao[:120],
                mensagem=mensagem,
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
            cached.certidao_codigo = codigo[:80]
            cached.emissao_data = emissao
            cached.validade_data = validade
            cached.situacao = situacao[:120]
            cached.mensagem = mensagem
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


def _extract_cnd_cpf_pdf_meta(pdf_bytes: bytes) -> dict[str, str]:
    """Extrai metadados da CND Federal (CPF) usando o motor `document_reader` (pyhanko/ToUnicode), com fallback zlib."""
    from app.services import document_reader

    meta: dict[str, str] = {}
    reading = document_reader.read_document(pdf_bytes, "cnd_cpf")
    if reading:
        if reading.number:
            meta["certidao_codigo"] = reading.number[:80]
        if reading.issued_on:
            meta["emissao_data"] = reading.issued_on.strftime("%d/%m/%Y")
        if reading.valid_until:
            meta["validade_data"] = reading.valid_until.strftime("%d/%m/%Y")
        if reading.extra.get("status"):
            meta["status"] = reading.extra["status"]
        if reading.extra.get("situacao"):
            meta["situacao"] = reading.extra["situacao"]
        if meta.get("certidao_codigo") or meta.get("validade_data") or meta.get("emissao_data"):
            return meta

    chunks: list[str] = []
    extracted_txt = document_reader.pdf_text(pdf_bytes)
    if extracted_txt:
        chunks.append(extracted_txt)
    try:
        chunks.append(pdf_bytes.decode("latin-1", errors="ignore"))
        for m in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", pdf_bytes, flags=re.DOTALL):
            try:
                chunks.append(zlib.decompress(m.group(1)).decode("latin-1", errors="ignore"))
            except Exception:
                continue
    except Exception:
        pass
    txt = "\n".join(chunks)
    m_ctrl = re.search(r"C[oó]digo\s+de\s+controle(?:\s+da\s+certid[aã]o)?\s*[:\-]?\s*([0-9A-F]{4}(?:\.[0-9A-F]{4}){3}|[A-Z0-9.\-]{8,40})", txt, flags=re.IGNORECASE)
    if m_ctrl and not meta.get("certidao_codigo"):
        meta["certidao_codigo"] = m_ctrl.group(1).strip().upper()[:80]
    m_emi = re.search(r"Emitida\s+(?:[àa]s\s+[\d:]+\s+do\s+dia\s+|em\s*[:\-]?\s*)(\d{2}/\d{2}/\d{4})", txt, flags=re.IGNORECASE)
    if m_emi and not meta.get("emissao_data"):
        meta["emissao_data"] = m_emi.group(1).strip()
    m_val = re.search(r"V[aá]lida\s+at[eé]\s*[:\-]?\s*(\d{2}/\d{2}/\d{4})", txt, flags=re.IGNORECASE)
    if m_val and not meta.get("validade_data"):
        meta["validade_data"] = m_val.group(1).strip()
    if re.search(r"POSITIVA\s+COM\s+EFEITOS\s+DE\s+NEGATIVA", txt, flags=re.IGNORECASE):
        meta["status"] = "positiva_com_efeitos"
        meta["situacao"] = "Positiva com efeitos de negativa"
    elif re.search(r"CERTID[AÃ]O\s+NEGATIVA", txt, flags=re.IGNORECASE):
        meta["status"] = "negativa"
        meta["situacao"] = "Negativa"
    return meta


def save_manual_cnd_cpf_pdf(
    db: Session,
    *,
    organization_id: int | None,
    cpf: Any,
    pdf_bytes: bytes,
    filename: str = "",
    requested_by: str = "",
    settings: Any | None = None,
) -> dict[str, Any]:
    """Armazena o PDF oficial da CND Federal (CPF) emitido manualmente na Receita Federal (0 créditos)."""
    s = settings or get_settings()
    digits = validate_cpf(cpf)
    if not pdf_bytes:
        raise CndFederalError("Envie o arquivo PDF da CND emitido na Receita Federal.", status_code=422)
    if len(pdf_bytes) > MAX_MANUAL_CND_PDF_BYTES:
        raise CndFederalError("O PDF da CND Federal ultrapassa o limite de 10 MB.", status_code=422)
    if not pdf_bytes.lstrip().startswith(b"%PDF"):
        raise CndFederalError("Arquivo inválido. Envie o PDF original baixado da Receita Federal.", status_code=422)

    extracted = _extract_cnd_cpf_pdf_meta(pdf_bytes)
    now = _now_utc()
    final_status = extracted.get("status") or "negativa"
    final_sit = extracted.get("situacao") or "Guardada"
    final_cod = extracted.get("certidao_codigo") or ""
    final_emi = extracted.get("emissao_data") or ""
    final_val = extracted.get("validade_data") or ""
    final_msg = f"Certidão {final_sit} anexada manualmente (0 créditos)."
    slug = re.sub(r"[^A-Za-z0-9_-]+", "", final_cod)[:40] or "manual"
    clean_fname = f"cnd_federal_{slug}.pdf"[:160]
    doc_h = hash_cpf(digits, settings=s)
    doc_m = mask_cpf(digits)
    expires_at = now + timedelta(days=180)
    payload = {
        "manual_upload": True,
        "original_filename": (filename or clean_fname)[:160],
        "certidao_codigo": final_cod,
        "emissao_data": final_emi,
        "validade_data": final_val,
        "situacao": final_sit,
        "doc_masked": doc_m,
    }

    lock = _get_lock(organization_id, doc_h)
    with lock:
        _lock_doc_pg(db, organization_id, doc_h)
        row = db.execute(
            select(CndFederalConsultation).where(
                _org_clause(CndFederalConsultation, organization_id),
                CndFederalConsultation.doc_hash == doc_h,
            )
        ).scalar_one_or_none()
        if row is None:
            row = CndFederalConsultation(
                organization_id=organization_id,
                doc_hash=doc_h,
                doc_masked=doc_m,
                status=final_status,
                conseguiu_emitir=True,
                certidao_codigo=final_cod[:80],
                emissao_data=final_emi[:20],
                validade_data=final_val[:20],
                situacao=final_sit[:120],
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
            row.conseguiu_emitir = True
            row.certidao_codigo = final_cod[:80]
            row.emissao_data = final_emi[:20]
            row.validade_data = final_val[:20]
            row.situacao = final_sit[:120]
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
