"""Consulta ao CAF (Cadastro Nacional da Agricultura Familiar — UFPA / MDA) via API Infosimples.

Documentação oficial:
- https://api.infosimples.com/consultas/docs.md
- https://api.infosimples.com/consultas/docs/mda/caf/ufpa.md

Garantias de segurança, LGPD e controle de custos:
1. Credencial (`INFOSIMPLES_API_TOKEN`) usada exclusivamente no backend; nunca exposta em logs, erros ou frontend.
2. Validação completa de CPF (dígitos verificadores) antes de chamar a API, evitando cobranças por parâmetro inválido.
3. Consentimento LGPD obrigatório (`consent_confirmed=True`) registrado na trilha de auditoria (`caf_consultation_logs`).
4. Cache persistente em banco (`caf_consultations`) por `(organization_id, sha256(cpf))`, incluindo `code=612`
   (não encontrado, que também é cobrado pela Infosimples), com TTL configurável (`INFOSIMPLES_CAF_CACHE_DAYS`).
5. Lock in-flight por `(organization_id, cpf_hash)` + cooldown de reconsulta forçada para impedir cobranças duplicadas
   por cliques repetidos ou abas simultâneas.
6. Limite mensal de consultas pagas por organização (`INFOSIMPLES_CAF_MONTHLY_LIMIT`) e zero retry automático em
   códigos cobráveis.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import struct
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import httpx
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.models.caf_consultation import CafConsultation, CafConsultationLog

logger = logging.getLogger(__name__)

INFOSIMPLES_CAF_URL = "https://api.infosimples.com/api/v2/consultas/mda/caf/ufpa"
INFOSIMPLES_SERVICE_STATUS_URL = "https://api.infosimples.com/api/admin/service"
INFOSIMPLES_CAF_SERVICE = "mda/caf/ufpa"
MDA_CAF_PORTAL_URL = "https://caf.mda.gov.br/consulta-publica/ufpa"
CAF_SOURCE = "CAF / MDA (Extrato Público UFPA · via Infosimples)"
MAX_RECEIPT_BYTES = 10 * 1024 * 1024  # 10 MB máximo por comprovante

_STATUS_CACHE_TTL_S = 300.0  # 5 minutos (no máximo 12 req/h; limite gratuito da Infosimples é 100/h)
_STATUS_CACHE_LOCK = threading.Lock()
_STATUS_CACHE: tuple[float, dict[str, Any]] | None = None

# Códigos Infosimples que representam erro transitório NÃO cobrado
_TRANSIENT_CODES = {600, 605, 609, 610, 613, 614, 615, 617, 618, 621, 622}

_INFLIGHT_GUARD = threading.Lock()
_INFLIGHT_LOCKS: dict[tuple[int, str], threading.Lock] = {}


class CafLookupError(Exception):
    """Erro controlado da consulta CAF, com status HTTP e mensagem segura para o usuário."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 422,
        code: int | str | None = None,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.retryable = retryable
        self.details = details


def _now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _get_lock(org_id: int | None, cpf_hash: str) -> threading.Lock:
    key = (int(org_id or 0), cpf_hash)
    with _INFLIGHT_GUARD:
        lock = _INFLIGHT_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _INFLIGHT_LOCKS[key] = lock
        return lock


def clean_cpf(raw: Any) -> str:
    return re.sub(r"\D+", "", str(raw or ""))


def validate_cpf(raw: Any) -> str:
    """Valida CPF brasileiro (11 dígitos + dígitos verificadores). Levanta CafLookupError se inválido."""
    digits = clean_cpf(raw)
    if len(digits) == 14:
        raise CafLookupError("O CAF (UFPA) é consultado por CPF de pessoa física, não por CNPJ.", status_code=422)
    if len(digits) != 11 or len(set(digits)) == 1:
        raise CafLookupError("Informe um CPF válido com 11 dígitos para consultar o CAF.", status_code=422)
    for pos in (9, 10):
        total = sum(int(digits[i]) * (pos + 1 - i) for i in range(pos))
        expected = (total * 10) % 11
        if expected == 10:
            expected = 0
        if int(digits[pos]) != expected:
            raise CafLookupError("CPF inválido. Confira os dígitos antes de consultar o CAF.", status_code=422)
    return digits


def mask_cpf(raw: Any) -> str:
    """Mascara o CPF no formato `***.456.789-**` para logs, persistência e exibição segura."""
    digits = clean_cpf(raw)
    if len(digits) != 11:
        return ""
    return f"***.{digits[3:6]}.{digits[6:9]}-**"


def _hmac_key(settings: Any | None = None) -> bytes:
    """Chave secreta para HMAC-SHA256 dos CPFs (dedicada ou derivada de SECRET_KEY)."""
    s = settings or get_settings()
    raw = (getattr(s, "infosimples_cpf_hash_key", None) or getattr(s, "secret_key", None) or "").strip()
    if not raw:
        raise CafLookupError("Configuração de segurança (SECRET_KEY / INFOSIMPLES_CPF_HASH_KEY) ausente.", status_code=503)
    return raw.encode("utf-8")


def hash_cpf(cpf_digits: str, *, settings: Any | None = None) -> str:
    """Calcula HMAC-SHA256 com chave secreta e domínio dedicado, impedindo reversão por rainbow table."""
    msg = f"sisgeo:caf:cpf:v1:{cpf_digits}".encode("ascii")
    return hmac.new(_hmac_key(settings), msg, hashlib.sha256).hexdigest()


def _advisory_lock_id(namespace: str, value: str) -> int:
    digest = hashlib.sha256(f"sisgeo:caf:lock:{namespace}:{value}".encode("utf-8")).digest()
    return struct.unpack(">q", digest[:8])[0]


def _acquire_pg_advisory_locks(db: Session, organization_id: int | None, cpf_hash: str) -> bool:
    """Adquire locks transacionais no PostgreSQL para serializar cota e CPF entre múltiplos processos/instâncias.

    Ordem fixa (organização -> CPF) para evitar deadlock. Em SQLite (testes), é no-op e usa o lock de thread.
    """
    bind = db.get_bind()
    dialect = getattr(getattr(bind, "dialect", None), "name", "")
    if dialect != "postgresql":
        return False
    org_key = str(organization_id if organization_id is not None else "global")
    db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": _advisory_lock_id("org_quota", org_key)})
    db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": _advisory_lock_id("org_cpf", f"{org_key}:{cpf_hash}")})
    return True


def is_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    return bool(getattr(s, "infosimples_caf_enabled", False) and (getattr(s, "infosimples_api_token", None) or "").strip())


def credit_cost(settings: Any | None = None) -> int:
    s = settings or get_settings()
    return max(1, int(getattr(s, "infosimples_caf_credit_cost", 1) or 1))


def clear_status_cache() -> None:
    """Limpa o cache em memória do status do serviço mda/caf/ufpa."""
    global _STATUS_CACHE
    with _STATUS_CACHE_LOCK:
        _STATUS_CACHE = None


def get_caf_service_status(
    *,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    """Consulta gratuita (`POST /api/admin/service`) sobre a disponibilidade atual do CAF na Infosimples.

    Usa cache em memória de 5 minutos (máx. 12 req/h) e degrada graciosamente se a checagem falhar.
    """
    global _STATUS_CACHE
    s = settings or get_settings()
    if not is_configured(s):
        return {
            "configured": False,
            "available": False,
            "status": "desativado",
            "paused": False,
            "success_rate": None,
            "duration_ms": None,
            "message": "Consulta automática ao CAF não está ativada neste ambiente.",
        }

    now_mono = time.monotonic()
    use_cache = client is None and settings is None
    if use_cache and not force_refresh:
        with _STATUS_CACHE_LOCK:
            if _STATUS_CACHE is not None and _STATUS_CACHE[0] > now_mono:
                return dict(_STATUS_CACHE[1])

    token = (getattr(s, "infosimples_api_token", None) or "").strip()
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(10.0, connect=5.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    try:
        resp = http.post(
            INFOSIMPLES_SERVICE_STATUS_URL,
            data={"token": token, "service": INFOSIMPLES_CAF_SERVICE},
        )
        resp.raise_for_status()
        body = resp.json()
    except Exception as exc:
        logger.debug("Falha ao consultar status gratuito do CAF na Infosimples: %s", type(exc).__name__)
        return {
            "configured": True,
            "available": True,
            "status": "desconhecido",
            "paused": False,
            "success_rate": None,
            "duration_ms": None,
            "message": "",
        }
    finally:
        if own:
            http.close()

    data = body.get("data") if isinstance(body, dict) and isinstance(body.get("data"), dict) else {}
    if int(body.get("code") or 0) != 200 or not data:
        return {
            "configured": True,
            "available": True,
            "status": "desconhecido",
            "paused": False,
            "success_rate": None,
            "duration_ms": None,
            "message": "",
        }

    paused = bool(data.get("paused"))
    try:
        success_rate = float(data["success_rate"]) if data.get("success_rate") is not None else None
    except (TypeError, ValueError):
        success_rate = None
    try:
        duration_ms = int(data["duration_ms"]) if data.get("duration_ms") is not None else None
    except (TypeError, ValueError):
        duration_ms = None

    if paused or (success_rate is not None and success_rate <= 0.0):
        status = "indisponivel"
        available = False
        message = "O serviço de consulta ao CAF (MDA) está temporariamente indisponível na origem. Tente novamente mais tarde."
    elif success_rate is not None and success_rate < 0.5:
        status = "instavel"
        available = True
        message = "O portal do CAF (MDA) está com instabilidade no momento; a consulta pode demorar mais que o normal."
    else:
        status = "disponivel"
        available = True
        message = ""

    result = {
        "configured": True,
        "available": available,
        "status": status,
        "paused": paused,
        "success_rate": round(success_rate, 3) if success_rate is not None else None,
        "duration_ms": duration_ms,
        "message": message,
    }
    if use_cache:
        with _STATUS_CACHE_LOCK:
            _STATUS_CACHE = (now_mono + _STATUS_CACHE_TTL_S, dict(result))
    return result


def _sanitize_ufpa_item(raw_item: dict[str, Any]) -> dict[str, Any]:
    """Normaliza e sanitiza o item UFPA retornado pela Infosimples, mascarando CPFs dos familiares."""
    esp = raw_item.get("especificacao_ufpa") or {}
    info = raw_item.get("informacoes_ufpa") or {}
    ent = raw_item.get("entidade_responsavel_inscricao") or {}

    membros = []
    for m in raw_item.get("composicao_familiar") or []:
        if not isinstance(m, dict):
            continue
        membros.append({
            "nome": str(m.get("nome") or "").strip(),
            "cpf_masked": mask_cpf(m.get("cpf")),
            "parentesco": str(m.get("relacao_parentesco_declarante") or "").strip(),
            "mao_de_obra_familiar": str(m.get("mao_de_obra_familiar") or "").strip(),
        })

    associativas = []
    for fa in raw_item.get("formas_associativas") or []:
        if not isinstance(fa, dict):
            continue
        associativas.append({
            "razao_social": str(fa.get("razao_social") or "").strip(),
            "cnpj": str(fa.get("cnpj") or "").strip(),
            "responsavel_legal": str(fa.get("responsavel_legal") or "").strip(),
            "entidade_emissora": str(fa.get("entidade_emissora") or "").strip(),
        })

    return {
        "numero_ufpa": str(raw_item.get("numero_ufpa") or "").strip(),
        "situacao": str(raw_item.get("situacao") or "").strip(),
        "data_inscricao": str(raw_item.get("data_inscricao") or "").strip(),
        "ultima_atualizacao": str(raw_item.get("ultima_atualizacao") or "").strip(),
        "data_validade": str(raw_item.get("data_validade") or "").strip(),
        "data_emissao_documento": str(raw_item.get("data_emissao_documento") or "").strip(),
        "enquadramento_pronaf": str(raw_item.get("enquadramento_pronaf") or "").strip(),
        "atividade_principal": str(esp.get("atividade_principal") or "").strip(),
        "caracterizacao_ufpa": str(esp.get("caracterizacao_ufpa") or "").strip(),
        "informacoes_ufpa": {
            "numero_imoveis_explorados": str(info.get("numero_imoveis_explorados") or "").strip(),
            "condicao_posse": str(info.get("condicao_posse_uso_terra_imovel_principal") or "").strip(),
            "tamanho_imovel_principal": str(info.get("tamanho_imovel_principal") or "").strip(),
            "total_estabelecimento_ha": str(info.get("total_estabelecimento_ha") or "").strip(),
            "municipio_uf": str(info.get("municipio_uf") or "").strip(),
        },
        "entidade_responsavel": {
            "entidade": str(ent.get("entidade") or "").strip(),
            "cnpj": str(ent.get("cnpj") or "").strip(),
            "cadastrador": str(ent.get("cadastrador") or "").strip(),
        },
        "composicao_familiar": membros,
        "formas_associativas": associativas,
    }


def _format_cached_row(row: CafConsultation, *, from_cache: bool) -> dict[str, Any]:
    payload = row.payload if isinstance(row.payload, dict) else {}
    consulted = row.consulted_at
    expires = row.expires_at
    return {
        "status": row.status,
        "from_cache": from_cache,
        "cpf_masked": row.cpf_masked,
        "numero_ufpa": row.numero_ufpa,
        "situacao": row.situacao,
        "enquadramento_pronaf": row.enquadramento_pronaf,
        "data_validade": row.data_validade,
        "ufpa": payload if row.status == "encontrado" else None,
        "has_receipt": bool(row.receipt_filename),
        "receipt_content_type": row.receipt_content_type or "",
        "consulted_at": consulted.strftime("%d/%m/%Y %H:%M") if consulted else "",
        "consulted_at_iso": consulted.isoformat() if consulted else "",
        "expires_at_iso": expires.isoformat() if expires else "",
        "source": CAF_SOURCE,
    }


def _download_receipt(
    http: httpx.Client,
    site_receipts: Any,
    numero_ufpa: str,
) -> tuple[bytes | None, str, str]:
    """Baixa com segurança o comprovante oficial de `site_receipts` (HTTPS, máx. 5 MB). Nunca falha a consulta."""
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
        if not content or len(content) > MAX_RECEIPT_BYTES:
            return None, "", ""
        ct_raw = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
        is_pdf = content.startswith(b"%PDF") or ct_raw == "application/pdf"
        content_type = "application/pdf" if is_pdf else (ct_raw or "text/html")
        ext = "pdf" if is_pdf else "html"
        slug = re.sub(r"[^A-Za-z0-9_-]+", "", numero_ufpa)[:40] or "ufpa"
        filename = f"extrato_caf_{slug}.{ext}"
        return content, content_type[:80], filename[:160]
    except Exception as exc:
        logger.warning("Não foi possível baixar o comprovante site_receipts do CAF: %s", type(exc).__name__)
        return None, "", ""


def get_cached_receipt(
    db: Session,
    organization_id: int | None,
    cpf: Any,
    *,
    settings: Any | None = None,
) -> tuple[bytes, str, str] | None:
    """Retorna `(bytes, content_type, filename)` do comprovante oficial guardado em cache, se existir."""
    digits = clean_cpf(cpf)
    if len(digits) != 11:
        return None
    row = db.execute(
        select(CafConsultation)
        .options(undefer(CafConsultation.receipt_bytes))
        .where(
            _org_clause(CafConsultation, organization_id),
            CafConsultation.cpf_hash == hash_cpf(digits, settings=settings),
        )
    ).scalar_one_or_none()
    if row is None or not row.receipt_bytes or not row.receipt_filename:
        return None
    return row.receipt_bytes, row.receipt_content_type or "application/octet-stream", row.receipt_filename


def _org_clause(model: Any, organization_id: int | None):
    if organization_id is None:
        return model.organization_id.is_(None)
    return model.organization_id == organization_id


def _find_cache_row(db: Session, organization_id: int | None, cpf_hash: str) -> CafConsultation | None:
    return db.execute(
        select(CafConsultation).where(
            _org_clause(CafConsultation, organization_id),
            CafConsultation.cpf_hash == cpf_hash,
        )
    ).scalar_one_or_none()


def get_cached_caf(db: Session, organization_id: int | None, cpf: Any, *, settings: Any | None = None) -> dict[str, Any] | None:
    """Lê apenas do cache em banco (custo zero, nunca chama a Infosimples)."""
    digits = clean_cpf(cpf)
    if len(digits) != 11:
        return None
    row = _find_cache_row(db, organization_id, hash_cpf(digits, settings=settings))
    if row is None or (row.expires_at and row.expires_at <= _now_utc()):
        return None
    return _format_cached_row(row, from_cache=True)


def get_cached_caf_map(db: Session, organization_id: int | None, cpfs: list[str], *, settings: Any | None = None) -> dict[str, dict[str, Any]]:
    """Busca em lote no cache em banco (1 query SQL) retornando `{cpf_11_digitos: caf_dict}`."""
    clean_map = {hash_cpf(d, settings=settings): d for d in (clean_cpf(c) for c in cpfs) if len(d) == 11}
    if not clean_map:
        return {}
    now = _now_utc()
    rows = db.execute(
        select(CafConsultation).where(
            _org_clause(CafConsultation, organization_id),
            CafConsultation.cpf_hash.in_(list(clean_map.keys())),
            CafConsultation.expires_at > now,
        )
    ).scalars().all()
    return {clean_map[r.cpf_hash]: _format_cached_row(r, from_cache=True) for r in rows if r.cpf_hash in clean_map}


def monthly_billable_count(db: Session, organization_id: int | None) -> int:
    """Conta quantas consultas CAF pagas (billable=True) a organização fez no mês atual."""
    now = _now_utc()
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    val = db.execute(
        select(func.count(CafConsultationLog.id)).where(
            _org_clause(CafConsultationLog, organization_id),
            CafConsultationLog.billable.is_(True),
            CafConsultationLog.created_at >= month_start,
        )
    ).scalar_one()
    return int(val or 0)


def _record_log(
    db: Session,
    *,
    organization_id: int | None,
    cpf_h: str,
    cpf_m: str,
    requested_by: str,
    consent_confirmed: bool,
    cache_hit: bool,
    billable: bool,
    price_brl: float,
    infosimples_code: int | None,
    status: str,
) -> None:
    db.add(CafConsultationLog(
        organization_id=organization_id,
        cpf_hash=cpf_h,
        cpf_masked=cpf_m,
        requested_by=(requested_by or "")[:255],
        consent_confirmed=consent_confirmed,
        cache_hit=cache_hit,
        billable=billable,
        price_brl=round(float(price_brl or 0.0), 4),
        infosimples_code=infosimples_code,
        status=status[:32],
    ))


def _parse_price(header: dict[str, Any]) -> float:
    try:
        return float(str(header.get("price") or "0").replace(",", "."))
    except (TypeError, ValueError):
        return 0.0


def _error_for_infosimples_code(code: int, code_message: str) -> CafLookupError:
    if code in (601, 602, 603):
        return CafLookupError(
            "A integração da consulta CAF está temporariamente indisponível por configuração da credencial. Avise o suporte.",
            status_code=503,
            code=code,
        )
    if code == 605:
        return CafLookupError(
            "O portal do CAF (MDA) demorou mais do que o esperado para responder. Essa tentativa não foi cobrada; tente novamente em instantes.",
            status_code=504,
            code=code,
            retryable=True,
        )
    if code in (606, 607, 608):
        return CafLookupError(
            "O CPF informado não foi aceito pelo portal do CAF (MDA). Confira os dígitos.",
            status_code=422,
            code=code,
        )
    if code in (609, 610, 613, 614, 615, 617, 618):
        return CafLookupError(
            "O portal oficial do CAF (MDA) está instável ou indisponível no momento. Tente novamente em alguns minutos.",
            status_code=503,
            code=code,
            retryable=True,
        )
    if code == 622:
        return CafLookupError(
            "Muitas consultas seguidas para este CPF. Aguarde alguns minutos antes de tentar novamente.",
            status_code=429,
            code=code,
            retryable=True,
        )
    if code in (611, 619, 620):
        return CafLookupError(
            "O portal do CAF retornou dados incompletos ou recusou a consulta para este CPF.",
            status_code=422,
            code=code,
        )
    return CafLookupError(
        code_message or "Não foi possível consultar o CAF agora. Tente novamente mais tarde.",
        status_code=502,
        code=code,
        retryable=code in _TRANSIENT_CODES,
    )


def consult_caf(
    db: Session,
    *,
    organization_id: int | None,
    cpf: Any,
    consent_confirmed: bool,
    requested_by: str,
    force_refresh: bool = False,
    client: httpx.Client | None = None,
    settings: Any | None = None,
    check_service_status: bool | None = None,
) -> dict[str, Any]:
    """Consulta o CAF/UFPA por CPF com cache persistente, lock anti-duplicidade, LGPD e controle de custos."""
    s = settings or get_settings()
    cpf_digits = validate_cpf(cpf)
    if not consent_confirmed:
        raise CafLookupError(
            "Confirme que possui autorização do titular (LGPD) antes de consultar o CPF no CAF.",
            status_code=422,
        )
    if not is_configured(s):
        raise CafLookupError(
            "A consulta automática ao CAF ainda não está ativada neste ambiente.",
            status_code=503,
        )

    cpf_h = hash_cpf(cpf_digits, settings=s)
    cpf_m = mask_cpf(cpf_digits)
    lock = _get_lock(organization_id, cpf_h)

    with lock:
        _acquire_pg_advisory_locks(db, organization_id, cpf_h)
        now = _now_utc()
        cached = _find_cache_row(db, organization_id, cpf_h)
        cooldown_min = max(0, int(getattr(s, "infosimples_caf_refresh_cooldown_min", 10) or 0))
        if cached is not None and cached.expires_at and cached.expires_at > now:
            recently_checked = (
                cached.consulted_at is not None
                and cooldown_min > 0
                and (now - cached.consulted_at) < timedelta(minutes=cooldown_min)
            )
            if not force_refresh or recently_checked:
                _record_log(
                    db,
                    organization_id=organization_id,
                    cpf_h=cpf_h,
                    cpf_m=cpf_m,
                    requested_by=requested_by,
                    consent_confirmed=True,
                    cache_hit=True,
                    billable=False,
                    price_brl=0.0,
                    infosimples_code=cached.infosimples_code,
                    status=cached.status,
                )
                db.commit()
                out = _format_cached_row(cached, from_cache=True)
                if force_refresh and recently_checked:
                    out["cooldown_notice"] = f"Consulta já atualizada há menos de {cooldown_min} min; exibindo o resultado em cache."
                return out

        should_check_status = (client is None) if check_service_status is None else check_service_status
        if should_check_status:
            svc = get_caf_service_status(client=client, settings=s)
            if svc.get("status") == "indisponivel":
                raise CafLookupError(
                    svc.get("message") or "O serviço de consulta ao CAF (MDA) está temporariamente indisponível na origem.",
                    status_code=503,
                    retryable=True,
                )

        # Modelo de créditos, igual à certidão do IBAMA: debita antes da chamada paga e devolve se a origem não cobrar.
        from app.services import sisgeo_credits

        cost = credit_cost(s)
        try:
            new_balance = sisgeo_credits.consume_credits(
                db, organization_id, cost, service="caf", reference_id=cpf_h[:16],
                description=f"Consulta CAF ({cpf_m})", actor_email=requested_by,
            )
        except sisgeo_credits.InsufficientCreditsError as exc:
            raise CafLookupError("Faltam créditos para consultar o CAF por aqui. Pelo site do MDA a consulta é gratuita.", status_code=402) from exc

        def refund(why: str) -> None:
            sisgeo_credits.refund_credits(
                db, organization_id, cost, service="caf", reference_id=cpf_h[:16],
                description=f"Estorno automático CAF ({why})", actor_email=requested_by,
            )

        timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
        token = (getattr(s, "infosimples_api_token", None) or "").strip()

        own = client is None
        http = client or httpx.Client(
            timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0),
            headers={"User-Agent": "SiSFarm-SiSGeo/1.0"},
        )
        receipt_bytes: bytes | None = None
        receipt_ct = ""
        receipt_name = ""
        try:
            resp = http.post(
                INFOSIMPLES_CAF_URL,
                data={
                    "token": token,
                    "cpf": cpf_digits,
                    "timeout": str(timeout_s),
                },
            )
            if resp.status_code in (401, 402, 403):
                refund(f"HTTP {resp.status_code}")
            if resp.status_code in (401, 403):
                logger.error("Infosimples CAF retornou HTTP %s (verifique INFOSIMPLES_API_TOKEN)", resp.status_code)
                raise CafLookupError(
                    "Credencial da integração CAF recusada. Avise o administrador.",
                    status_code=503,
                )
            if resp.status_code == 402:
                logger.error("Infosimples CAF retornou HTTP 402 (sem saldo na conta)")
                raise CafLookupError(
                    "A integração da consulta CAF está sem saldo disponível no momento. Avise o administrador.",
                    status_code=503,
                )
            resp.raise_for_status()
            body = resp.json()
            if int(body.get("code") or 0) == 200 and body.get("site_receipts"):
                first_raw = body["data"][0] if isinstance(body.get("data"), list) and body["data"] else {}
                ufpa_num = str((first_raw or {}).get("numero_ufpa") or "") if isinstance(first_raw, dict) else ""
                receipt_bytes, receipt_ct, receipt_name = _download_receipt(http, body.get("site_receipts"), ufpa_num)
        except CafLookupError:
            raise
        except httpx.TimeoutException as exc:
            logger.warning("Timeout local ao consultar CAF (%s): %s", cpf_m, type(exc).__name__)
            refund("tempo esgotado")
            _record_log(
                db,
                organization_id=organization_id,
                cpf_h=cpf_h,
                cpf_m=cpf_m,
                requested_by=requested_by,
                consent_confirmed=True,
                cache_hit=False,
                billable=False,
                price_brl=0.0,
                infosimples_code=605,
                status="timeout",
            )
            db.commit()
            raise CafLookupError(
                "A consulta ao CAF demorou demais para responder. Tente novamente em instantes.",
                status_code=504,
                code=605,
                retryable=True,
            ) from exc
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("Erro HTTP ao consultar CAF (%s): %s", cpf_m, type(exc).__name__)
            refund(type(exc).__name__)
            raise CafLookupError(
                "Não foi possível conectar ao serviço de consulta do CAF agora. Tente novamente mais tarde.",
                status_code=502,
                retryable=True,
            ) from exc
        finally:
            if own:
                http.close()

        code = int(body.get("code") or 0)
        code_message = str(body.get("code_message") or "")
        header = body.get("header") or {}
        billable = bool(header.get("billable"))
        price_brl = _parse_price(header)

        if code not in (200, 612):
            logger.info("Infosimples CAF (%s) retornou código %s (billable=%s)", cpf_m, code, billable)
            if not billable:
                refund(f"código {code} não cobrado")
            _record_log(
                db,
                organization_id=organization_id,
                cpf_h=cpf_h,
                cpf_m=cpf_m,
                requested_by=requested_by,
                consent_confirmed=True,
                cache_hit=False,
                billable=billable,
                price_brl=price_brl,
                infosimples_code=code,
                status=f"erro_{code}",
            )
            db.commit()
            raise _error_for_infosimples_code(code, code_message)

        cache_days = max(1, int(getattr(s, "infosimples_caf_cache_days", 30) or 30))
        expires_at = now + timedelta(days=cache_days)

        if code == 200 and body.get("data"):
            first = body["data"][0] if isinstance(body["data"], list) else body["data"]
            ufpa = _sanitize_ufpa_item(first if isinstance(first, dict) else {})
            status = "encontrado"
            numero_ufpa = ufpa["numero_ufpa"]
            situacao = ufpa["situacao"]
            enquadramento = ufpa["enquadramento_pronaf"]
            validade = ufpa["data_validade"]
            payload = ufpa
        else:
            status = "nao_encontrado"
            numero_ufpa = ""
            situacao = ""
            enquadramento = ""
            validade = ""
            payload = {}

        if cached is None:
            cached = CafConsultation(
                organization_id=organization_id,
                cpf_hash=cpf_h,
                cpf_masked=cpf_m,
                status=status,
                numero_ufpa=numero_ufpa,
                situacao=situacao,
                enquadramento_pronaf=enquadramento,
                data_validade=validade,
                payload=payload,
                receipt_bytes=receipt_bytes,
                receipt_content_type=receipt_ct,
                receipt_filename=receipt_name,
                infosimples_code=code,
                billable=billable,
                price_brl=price_brl,
                consent_confirmed=True,
                requested_by=(requested_by or "")[:255],
                consulted_at=now,
                expires_at=expires_at,
            )
            db.add(cached)
        else:
            cached.status = status
            cached.numero_ufpa = numero_ufpa
            cached.situacao = situacao
            cached.enquadramento_pronaf = enquadramento
            cached.data_validade = validade
            cached.payload = payload
            cached.receipt_bytes = receipt_bytes
            cached.receipt_content_type = receipt_ct
            cached.receipt_filename = receipt_name
            cached.infosimples_code = code
            cached.billable = billable
            cached.price_brl = price_brl
            cached.consent_confirmed = True
            cached.requested_by = (requested_by or "")[:255]
            cached.consulted_at = now
            cached.expires_at = expires_at

        _record_log(
            db,
            organization_id=organization_id,
            cpf_h=cpf_h,
            cpf_m=cpf_m,
            requested_by=requested_by,
            consent_confirmed=True,
            cache_hit=False,
            billable=billable,
            price_brl=price_brl,
            infosimples_code=code,
            status=status,
        )
        db.commit()
        db.refresh(cached)
        out = _format_cached_row(cached, from_cache=False)
        out["credits_charged"] = cost
        out["credits_balance"] = new_balance
        return out


def save_manual_caf_pdf(
    db: Session,
    *,
    organization_id: int | None,
    cpf: Any,
    pdf_bytes: bytes,
    filename: str = "",
    client_name: str = "",
    requested_by: str = "",
    settings: Any | None = None,
) -> dict[str, Any]:
    """Guarda o PDF do Extrato CAF emitido manualmente no portal do MDA, lendo os campos via `document_reader` (custo zero)."""
    from app.services import document_reader

    s = settings or get_settings()
    cpf_digits = validate_cpf(cpf)
    if not pdf_bytes:
        raise CafLookupError("Envie o arquivo PDF do Extrato CAF.", status_code=422)
    if len(pdf_bytes) > MAX_RECEIPT_BYTES:
        raise CafLookupError("O PDF do Extrato CAF ultrapassa o limite de 10 MB.", status_code=422)
    if not pdf_bytes.lstrip().startswith(b"%PDF"):
        raise CafLookupError("Arquivo inválido. Envie o PDF original do Extrato CAF.", status_code=422)

    reading = document_reader.read_document(pdf_bytes, "caf")
    if reading:
        pdf_cpfs = [c for c in (reading.extra.get("cpfs") or "").split(",") if len(c) == 11]
        pdf_masked = [m for m in (reading.extra.get("masked_cpfs") or "").split(",") if len(m) == 6]
        matched_full = cpf_digits in pdf_cpfs
        matched_masked = cpf_digits[3:9] in pdf_masked
        if (pdf_cpfs or pdf_masked) and not (matched_full or matched_masked):
            found_cpf_label = (
                f"{pdf_cpfs[0][:3]}.{pdf_cpfs[0][3:6]}.{pdf_cpfs[0][6:9]}-{pdf_cpfs[0][9:]}"
                if pdf_cpfs
                else f"***.{pdf_masked[0][:3]}.{pdf_masked[0][3:]}-**"
            )
            expected_cpf_label = f"{cpf_digits[:3]}.{cpf_digits[3:6]}.{cpf_digits[6:9]}-{cpf_digits[9:]}"
            raise CafLookupError(
                "Este Extrato CAF pertence a outro CPF e não foi salvo neste cliente.",
                status_code=409,
                code="client_mismatch",
                details={
                    "expected_name": (client_name or "").strip(),
                    "expected_cpf": expected_cpf_label,
                    "found_name": (reading.extra.get("titular") or "").strip(),
                    "found_cpf": found_cpf_label,
                    "numero_ufpa": (reading.number or "").strip(),
                },
            )

    now = _now_utc()
    numero = (reading.number or "").strip()[:80]
    situacao = (reading.extra.get("situacao") or "ATIVA").strip()[:40] if reading else "Guardado"
    enquadramento = (reading.extra.get("enquadramento_pronaf") or "").strip()[:80]
    validade = reading.valid_until.strftime("%d/%m/%Y") if reading.valid_until else ""
    payload = {
        "manual_upload": True,
        "numero_ufpa": numero,
        "situacao": situacao,
        "enquadramento_pronaf": enquadramento,
        "data_validade": validade,
        "atividade_principal": (reading.extra.get("atividade_principal") or "").strip()[:120],
        "informacoes_ufpa": {
            "municipio_uf": (reading.extra.get("municipio_uf") or "").strip()[:80],
            "condicao_posse": (reading.extra.get("condicao_posse") or "").strip()[:80],
        },
        "composicao_familiar": [],
    }
    slug = re.sub(r"[^A-Za-z0-9_-]+", "", numero)[:40] or "manual"
    clean_fname = f"extrato_caf_{slug}.pdf"[:160]
    cpf_h = hash_cpf(cpf_digits, settings=s)
    cpf_m = mask_cpf(cpf_digits)
    expires_at = now + timedelta(days=365)

    lock = _get_lock(organization_id, cpf_h)
    with lock:
        _acquire_pg_advisory_locks(db, organization_id, cpf_h)
        row = db.execute(
            select(CafConsultation).where(
                _org_clause(CafConsultation, organization_id),
                CafConsultation.cpf_hash == cpf_h,
            )
        ).scalar_one_or_none()
        if row is None:
            row = CafConsultation(
                organization_id=organization_id,
                cpf_hash=cpf_h,
                cpf_masked=cpf_m,
                status="encontrado",
                numero_ufpa=numero,
                situacao=situacao,
                enquadramento_pronaf=enquadramento,
                data_validade=validade,
                payload=payload,
                receipt_bytes=pdf_bytes,
                receipt_content_type="application/pdf",
                receipt_filename=clean_fname,
                infosimples_code=0,
                billable=False,
                price_brl="0.00",
                consent_confirmed=True,
                requested_by=(requested_by or "")[:255],
                consulted_at=now,
                expires_at=expires_at,
            )
            db.add(row)
        else:
            row.status = "encontrado"
            row.numero_ufpa = numero
            row.situacao = situacao
            row.enquadramento_pronaf = enquadramento
            row.data_validade = validade
            row.payload = payload
            row.receipt_bytes = pdf_bytes
            row.receipt_content_type = "application/pdf"
            row.receipt_filename = clean_fname
            row.infosimples_code = 0
            row.billable = False
            row.price_brl = "0.00"
            row.consent_confirmed = True
            row.requested_by = (requested_by or "")[:255]
            row.consulted_at = now
            row.expires_at = expires_at
        db.commit()
        db.refresh(row)
        return _format_cached_row(row, from_cache=False)


def clear_caf_nao_pronaf(db: Session, *, organization_id: int | None, cpf: Any, requested_by: str = "", settings: Any | None = None) -> None:
    """Desfaz a marcação "Não é público do Pronaf". Consulta ou PDF guardado não é tocado."""
    cpf_h = hash_cpf(validate_cpf(cpf), settings=settings or get_settings())
    with _get_lock(organization_id, cpf_h):
        _acquire_pg_advisory_locks(db, organization_id, cpf_h)
        row = db.execute(
            select(CafConsultation).where(
                _org_clause(CafConsultation, organization_id),
                CafConsultation.cpf_hash == cpf_h,
                CafConsultation.status == "nao_pronaf",
            )
        ).scalar_one_or_none()
        if row is not None:
            db.delete(row)
        db.commit()


def delete_caf(db: Session, *, organization_id: int | None, cpf: Any, requested_by: str = "", settings: Any | None = None) -> bool:
    """Apaga o CAF guardado do cliente, com o PDF junto. A marcação "Não é público do Pronaf" não é tocada. False quando não havia."""
    cpf_digits = validate_cpf(cpf)
    cpf_h = hash_cpf(cpf_digits, settings=settings or get_settings())
    with _get_lock(organization_id, cpf_h):
        _acquire_pg_advisory_locks(db, organization_id, cpf_h)
        rows = db.execute(
            select(CafConsultation).where(
                _org_clause(CafConsultation, organization_id),
                CafConsultation.cpf_hash == cpf_h,
                CafConsultation.status != "nao_pronaf",
            )
        ).scalars().all()
        for row in rows:
            db.delete(row)
        if rows:  # fica só o registro de quem excluiu e quando, sem dados do documento
            _record_log(
                db, organization_id=organization_id, cpf_h=cpf_h, cpf_m=mask_cpf(cpf_digits), requested_by=requested_by, consent_confirmed=False,
                cache_hit=False, billable=False, price_brl=0.0, infosimples_code=None, status="excluido",
            )
        db.commit()
    return bool(rows)


def mark_caf_nao_pronaf(
    db: Session,
    *,
    organization_id: int | None,
    cpf: Any,
    requested_by: str = "",
    settings: Any | None = None,
) -> dict[str, Any]:
    """Marca o cliente como 'Não é público do Pronaf' para dispensar consulta ao CAF (custo zero)."""
    s = settings or get_settings()
    cpf_digits = validate_cpf(cpf)
    now = _now_utc()
    cpf_h = hash_cpf(cpf_digits, settings=s)
    cpf_m = mask_cpf(cpf_digits)
    expires_at = now + timedelta(days=3650)

    lock = _get_lock(organization_id, cpf_h)
    with lock:
        _acquire_pg_advisory_locks(db, organization_id, cpf_h)
        row = db.execute(
            select(CafConsultation).where(
                _org_clause(CafConsultation, organization_id),
                CafConsultation.cpf_hash == cpf_h,
            )
        ).scalar_one_or_none()
        if row is None:
            row = CafConsultation(
                organization_id=organization_id,
                cpf_hash=cpf_h,
                cpf_masked=cpf_m,
                status="nao_pronaf",
                numero_ufpa="",
                situacao="Não é público do Pronaf",
                enquadramento_pronaf="",
                data_validade="",
                payload={"nao_pronaf": True},
                receipt_bytes=None,
                receipt_content_type="",
                receipt_filename="",
                infosimples_code=0,
                billable=False,
                price_brl="0.00",
                consent_confirmed=True,
                requested_by=(requested_by or "")[:255],
                consulted_at=now,
                expires_at=expires_at,
            )
            db.add(row)
        else:
            row.status = "nao_pronaf"
            row.numero_ufpa = ""
            row.situacao = "Não é público do Pronaf"
            row.enquadramento_pronaf = ""
            row.data_validade = ""
            row.payload = {"nao_pronaf": True}
            row.receipt_bytes = None
            row.receipt_content_type = ""
            row.receipt_filename = ""
            row.infosimples_code = 0
            row.billable = False
            row.price_brl = "0.00"
            row.consent_confirmed = True
            row.requested_by = (requested_by or "")[:255]
            row.consulted_at = now
            row.expires_at = expires_at
        db.commit()
        db.refresh(row)
        return _format_cached_row(row, from_cache=False)
