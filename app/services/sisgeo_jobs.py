"""Fila de análises do SiSGeo no PostgreSQL: pedido, limites, tentativas, cancelamento e recuperação de falhas.

A requisição só grava o pedido; run_jobs_loop envia ao executor e acompanha. Nenhuma conexão do banco fica aberta
enquanto a análise roda. As novas tentativas são decididas só aqui, então o fornecedor deve ser configurado sem retry.
Toda mudança de estado confere o estado e a tentativa anteriores, para uma resposta atrasada não sobrescrever outra.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.core.timezone import today_in_app_timezone
from app.models.sisgeo_job import SisgeoJob
from app.services.sisgeo_executors import Executor, get_executor
from sisgeo_worker import contract

logger = logging.getLogger(__name__)

QUEUED, RUNNING, DONE, FAILED, CANCELED = "na_fila", "processando", "pronto", "erro", "cancelado"
ACTIVE = (QUEUED, RUNNING)
MAX_PENDING_PER_USER = 5
RETRY_BASE_S = 10
SUBMIT_GRACE = timedelta(minutes=2)  # reinício entre reservar a tarefa e enviá-la ao executor
KEEP_RESULT = timedelta(hours=24)
MAX_WAIT = timedelta(hours=1)  # pedido esquecido (fila desligada e religada depois): ninguém mais espera, não gasta satélite
BREAKER_FAILURES, BREAKER_WINDOW = 3, timedelta(minutes=10)
INFRA_ERRORS = ("executor_indisponivel", "tempo_esgotado", "resposta_invalida")
_LOCK_KEY = 7_315_001  # trava do PostgreSQL: só uma instância por vez escolhe as próximas tarefas
_wake = threading.Event()

MESSAGES = {
    "executor_indisponivel": "O serviço de análise não respondeu agora.",
    "tempo_esgotado": "A análise demorou mais do que o esperado.",
    "resposta_invalida": "O serviço de análise devolveu uma resposta inválida.",
}


class JobLimitError(Exception):
    """Mensagem segura para mostrar ao usuário."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _limit(value: int) -> int:
    return max(int(value), 1)


# --------------------------------------------------------------------------- pedido

def available(db: Session, area_ha: float) -> bool:
    """A fila pode receber esta análise? Se não, a conferência segue no servidor Web com um motor leve."""
    settings = get_settings()
    if get_executor() is None or area_ha > settings.sisgeo_job_max_ha:
        return False
    if settings.sisgeo_jobs_monthly_limit > 0:
        month = datetime(*today_in_app_timezone().timetuple()[:2], 1, tzinfo=timezone.utc)
        used = db.scalar(select(func.count()).select_from(SisgeoJob).where(SisgeoJob.created_at >= month, SisgeoJob.attempts > 0))
        if used >= settings.sisgeo_jobs_monthly_limit:
            logger.warning("SiSGeo: limite mensal de %s análises atingido", settings.sisgeo_jobs_monthly_limit)
            return False
    # Disjuntor: com falhas seguidas do executor, não faz o usuário esperar outra.
    recent = db.execute(select(SisgeoJob.status, SisgeoJob.error_code)
                        .where(SisgeoJob.status.in_((DONE, FAILED)), SisgeoJob.finished_at >= _now() - BREAKER_WINDOW)
                        .order_by(SisgeoJob.finished_at.desc()).limit(BREAKER_FAILURES)).all()
    if len(recent) == BREAKER_FAILURES and all(s == FAILED and code in INFRA_ERRORS for s, code in recent):
        logger.warning("SiSGeo: executor com falhas seguidas; conferência no servidor Web")
        return False
    return True


def enqueue(db: Session, *, user_id: int, organization_id: int | None, geometry: dict[str, Any], area_ha: float, engine: int,
            sources: list[str] | None = None, profile: bool = False) -> SisgeoJob:
    """Grava o pedido. Se o mesmo pedido do usuário já está em andamento, devolve o que existe."""
    body = {"geometry": geometry, "engine": engine, "sources": sorted(sources) if sources else None, "profile": profile}
    request_key = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()

    def same() -> SisgeoJob | None:
        return db.scalar(select(SisgeoJob).where(SisgeoJob.user_id == user_id, SisgeoJob.request_key == request_key,
                                                 SisgeoJob.status.in_(ACTIVE)))

    existing = same()
    if existing:
        return existing
    pending = db.scalar(select(func.count()).select_from(SisgeoJob).where(SisgeoJob.user_id == user_id, SisgeoJob.status.in_(ACTIVE)))
    if pending >= MAX_PENDING_PER_USER:
        raise JobLimitError("Você já tem várias análises em andamento. Espere uma terminar e tente de novo.")
    job_id = uuid.uuid4().hex
    payload = contract.JobInput(job_id, geometry, engine, tuple(sources) if sources else None, profile).to_dict()
    job = SisgeoJob(id=job_id, organization_id=organization_id, user_id=user_id, request_key=request_key, status=QUEUED, engine=engine,
                    area_ha=area_ha, payload=json.dumps(payload), attempts=0, next_attempt_at=_now(), created_at=_now())
    db.add(job)
    try:
        db.commit()
    except IntegrityError:  # o mesmo pedido entrou entre a consulta e a gravação
        db.rollback()
        existing = same()
        if existing is None:
            raise
        return existing
    _wake.set()
    return job


def get_for_user(db: Session, job_id: str, user_id: int, *, with_result: bool = False) -> SisgeoJob | None:
    query = select(SisgeoJob).where(SisgeoJob.id == job_id, SisgeoJob.user_id == user_id)
    return db.scalar(query.options(undefer(SisgeoJob.result)) if with_result else query)


def cancel(db: Session, job_id: str, user_id: int) -> bool:
    """Cancela uma análise em andamento. Devolve False se ela não existe, não é do usuário ou já terminou."""
    job = get_for_user(db, job_id, user_id)
    if job is None:
        return False
    changed = db.execute(update(SisgeoJob).where(SisgeoJob.id == job_id, SisgeoJob.status.in_(ACTIVE))
                         .values(status=CANCELED, finished_at=_now()).execution_options(synchronize_session=False)).rowcount
    db.commit()
    if not changed:
        return False
    db.refresh(job)
    ref, executor = job.external_ref, get_executor()
    db.commit()  # devolve a conexão antes de falar com o executor
    if ref and executor is not None:
        _cancel_run(executor, ref)
    return True


# --------------------------------------------------------------------------- acompanhamento

def _cancel_run(executor: Executor, ref: str) -> None:
    try:
        executor.cancel(ref)
    except Exception:
        logger.exception("SiSGeo: não consegui cancelar a execução no executor")


def _change(sessions, job_id: str, attempt: int, **values: Any) -> bool:
    with sessions() as db:
        changed = db.execute(update(SisgeoJob)
                             .where(SisgeoJob.id == job_id, SisgeoJob.status == RUNNING, SisgeoJob.attempts == attempt)
                             .values(**values).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return bool(changed)


def _attempt_failed(sessions, job_id: str, attempt: int, code: str, message: str | None = None, *, retryable: bool = True) -> None:
    message = (message or MESSAGES.get(code) or "Não consegui concluir a análise agora.")[:300]
    values: dict[str, Any] = {"error_code": code[:40], "error_message": message, "external_ref": None}
    if retryable and attempt < _limit(get_settings().sisgeo_jobs_max_attempts):
        values.update(status=QUEUED, next_attempt_at=_now() + timedelta(seconds=RETRY_BASE_S * 2 ** (attempt - 1)))
    else:
        values.update(status=FAILED, finished_at=_now())
    if _change(sessions, job_id, attempt, **values):
        logger.warning("SiSGeo: análise %s, tentativa %s: %s → %s", job_id, attempt, code, values["status"])


def _finished(sessions, job_id: str, attempt: int, raw: Any) -> None:
    try:
        output = contract.parse_output(raw, job_id)
    except contract.ContractError as exc:
        logger.warning("SiSGeo: resposta recusada da análise %s: %s", job_id, exc)
        return _attempt_failed(sessions, job_id, attempt, "resposta_invalida")
    if output["status"] != "ok":
        error = output["error"]
        return _attempt_failed(sessions, job_id, attempt, error["code"], error["message"], retryable=error["retryable"])
    data, metrics = output["data"], output["metrics"]

    def number(value: Any) -> float | None:
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None

    _change(sessions, job_id, attempt, status=DONE, finished_at=_now(), result=json.dumps(data, ensure_ascii=False, allow_nan=False),
            engine_used=data["engine_version"], error_code=None, error_message=None,
            elapsed_s=number(metrics.get("elapsed_s")), cpu_s=number(metrics.get("cpu_s")), peak_mb=number(metrics.get("peak_mb")),
            eecu_s=number(data.get("eecu_s")), ai_cost_usd=number((data.get("vision_ai") or {}).get("total_cost_usd")))


def _follow(sessions, executor: Executor) -> None:
    with sessions() as db:
        db.execute(update(SisgeoJob).where(SisgeoJob.status == QUEUED, SisgeoJob.created_at < _now() - MAX_WAIT)
                   .values(status=FAILED, finished_at=_now(), error_code="fila_expirada", error_message="A análise esperou demais na fila.")
                   .execution_options(synchronize_session=False))
        db.commit()
        expired = SisgeoJob.deadline_at < _now()
        abandoned = SisgeoJob.started_at < _now() - SUBMIT_GRACE
        running = db.execute(select(SisgeoJob.id, SisgeoJob.attempts, SisgeoJob.external_ref, expired, abandoned)
                             .where(SisgeoJob.status == RUNNING)).all()
    for job_id, attempt, ref, is_expired, is_abandoned in running:
        if not ref:
            if is_abandoned:
                _attempt_failed(sessions, job_id, attempt, "executor_indisponivel")
            continue
        try:
            poll = executor.poll(ref)
        except Exception:
            logger.exception("SiSGeo: não consegui consultar a análise %s", job_id)
            poll = None
        if poll is not None and poll.state == "terminou":
            _finished(sessions, job_id, attempt, poll.output)
        elif poll is not None and poll.state == "perdido":
            _attempt_failed(sessions, job_id, attempt, "executor_indisponivel")
        elif is_expired:
            _cancel_run(executor, ref)
            _attempt_failed(sessions, job_id, attempt, "tempo_esgotado")


def claim_next(sessions, executor_name: str) -> tuple[str, int, dict[str, Any]] | None:
    """Reserva a próxima análise que cabe nos limites, sem nunca passar deles mesmo com duas instâncias do Web."""
    settings = get_settings()
    with sessions() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
        running = db.execute(select(SisgeoJob.user_id, SisgeoJob.organization_id).where(SisgeoJob.status == RUNNING)).all()
        if len(running) >= _limit(settings.sisgeo_jobs_max_global):
            return None
        per_user, per_org = _limit(settings.sisgeo_jobs_max_per_user), _limit(settings.sisgeo_jobs_max_per_org)
        users, orgs = [r[0] for r in running], [r[1] for r in running]
        query = select(SisgeoJob).where(SisgeoJob.status == QUEUED, SisgeoJob.next_attempt_at <= _now())
        full_users = [u for u in set(users) if users.count(u) >= per_user]
        full_orgs = [o for o in set(orgs) if o is not None and orgs.count(o) >= per_org]
        if full_users:
            query = query.where(SisgeoJob.user_id.not_in(full_users))
        if full_orgs:
            query = query.where(SisgeoJob.organization_id.is_(None) | SisgeoJob.organization_id.not_in(full_orgs))
        job = db.scalar(query.order_by(SisgeoJob.created_at, SisgeoJob.id).limit(1).with_for_update(skip_locked=True)
                        .options(undefer(SisgeoJob.payload)))
        if job is None:
            return None
        job.status, job.attempts, job.executor, job.external_ref = RUNNING, job.attempts + 1, executor_name, None
        job.started_at = _now()
        job.deadline_at = job.started_at + timedelta(minutes=_limit(settings.sisgeo_jobs_timeout_min))
        claimed = (job.id, job.attempts, json.loads(job.payload))
        db.commit()
        return claimed


def tick(sessions, executor: Executor) -> int:
    """Uma passada: acompanha o que está rodando e envia o que cabe. Devolve quantas análises seguem em andamento."""
    _follow(sessions, executor)
    while claimed := claim_next(sessions, executor.name):
        job_id, attempt, payload = claimed
        try:
            ref = executor.submit(payload, f"{job_id}-{attempt}")
        except Exception:
            logger.exception("SiSGeo: não consegui enviar a análise %s ao executor", job_id)
            _attempt_failed(sessions, job_id, attempt, "executor_indisponivel")
            continue
        if not _change(sessions, job_id, attempt, external_ref=ref):  # cancelada enquanto era enviada
            _cancel_run(executor, ref)
    with sessions() as db:
        return db.scalar(select(func.count()).select_from(SisgeoJob).where(SisgeoJob.status.in_(ACTIVE)))


def purge(sessions) -> int:
    """Apaga o perímetro e o resultado das análises terminadas há mais de um dia."""
    with sessions() as db:
        count = db.execute(update(SisgeoJob)
                           .where(SisgeoJob.finished_at < _now() - KEEP_RESULT,
                                  SisgeoJob.payload.is_not(None) | SisgeoJob.result.is_not(None))
                           .values(payload=None, result=None).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return count


async def run_jobs_loop(busy_s: float = 2, idle_s: int = 30) -> None:
    """Acompanha a fila: a cada 2 s com análise em andamento; parada, acorda com um pedido novo ou a cada 30 s."""
    from app.db.session import SessionLocal

    if get_executor() is None:
        return
    last_purge: datetime | None = None
    while True:
        active = 0
        try:
            executor = get_executor()
            if executor is not None:
                _wake.clear()
                active = await asyncio.to_thread(tick, SessionLocal, executor)
            if last_purge is None or _now() - last_purge > timedelta(hours=1):
                await asyncio.to_thread(purge, SessionLocal)
                last_purge = _now()
        except Exception:
            logger.exception("SiSGeo: falha ao acompanhar a fila de análises")
        if active:
            await asyncio.sleep(busy_s)
            continue
        for _ in range(idle_s):
            if _wake.is_set():
                break
            await asyncio.sleep(1)
