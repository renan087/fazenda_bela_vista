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
MAX_BUILDINGS_BYTES = 1_200_000  # construções do Google na tarefa; o Workflow aceita até 4 MB no total
RETRY_BASE_S = 10
CANCEL_GRACE = timedelta(minutes=5)  # depois do prazo, o próprio fornecedor já encerrou a execução
# Render Workflows, plano Flex (12/2026): CPU por hora e memória por GB-hora.
FLEX_CPU_USD_H, FLEX_GB_USD_H, FLEX_MAX_USD_H = 0.20, 0.05, 0.40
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
    "execucao_cancelada": "A análise foi interrompida.",
    "resposta_invalida": "O serviço de análise devolveu uma resposta inválida.",
}


class JobLimitError(Exception):
    """Mensagem segura para mostrar ao usuário."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _limit(value: int) -> int:
    return max(int(value), 1)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)  # o SQLite devolve sem fuso


def _number(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _interrupted_cost(executor: Executor, started_at: datetime | None) -> float:
    """Execução sem métricas (cancelada, perdida, tempo esgotado): conta o teto do Flex pelo tempo decorrido."""
    if not executor.billed or started_at is None:
        return 0.0
    return max((_now() - _aware(started_at)).total_seconds(), 0) / 3600 * FLEX_MAX_USD_H


def _measured_cost(executor: Executor, output: dict[str, Any]) -> float:
    metrics, data = output["metrics"], output.get("data") or {}
    cost = (_number((data.get("vision_ai") or {}).get("total_cost_usd")) or 0.0) \
        + (_number(data.get("eecu_s")) or 0.0) / 3600 * max(get_settings().sisgeo_ee_usd_per_eecu_h, 0)
    if executor.billed:
        elapsed, cpu, peak = (_number(metrics.get(k)) or 0.0 for k in ("elapsed_s", "cpu_s", "peak_mb"))
        cost += cpu / 3600 * FLEX_CPU_USD_H + elapsed / 3600 * peak / 1024 * FLEX_GB_USD_H
    return cost


def _month_start() -> datetime:
    today = today_in_app_timezone()
    return datetime(today.year, today.month, 1, tzinfo=timezone.utc)


def month_cost(db: Session) -> float:
    return float(db.scalar(select(func.coalesce(func.sum(SisgeoJob.cost_usd), 0)).where(SisgeoJob.created_at >= _month_start())))


def month_usage(db: Session, *, organization_id: int | None = None, user_id: int | None = None) -> int:
    """Análises que contam na cota do mês: em andamento, prontas e as canceladas depois de começar. Falha não conta."""
    owner = SisgeoJob.user_id == user_id if user_id is not None else SisgeoJob.organization_id == organization_id
    return db.scalar(select(func.count()).select_from(SisgeoJob).where(
        owner, SisgeoJob.created_at >= _month_start(),
        SisgeoJob.status.in_((*ACTIVE, DONE)) | ((SisgeoJob.status == CANCELED) & (SisgeoJob.attempts > 0))))


def failed_recently(db: Session, user_id: int, window: timedelta = timedelta(minutes=30)) -> bool:
    """A última análise do usuário falhou há pouco? Só assim a tela pode pedir o motor reserva no servidor Web."""
    last = db.execute(select(SisgeoJob.status, SisgeoJob.created_at, SisgeoJob.finished_at).where(SisgeoJob.user_id == user_id)
                      .order_by(SisgeoJob.created_at.desc()).limit(1)).first()
    return bool(last and last[0] == FAILED and _aware(last[2] or last[1]) >= _now() - window)


def _over_budget(db: Session) -> bool:
    limit = get_settings().sisgeo_jobs_monthly_usd
    return limit > 0 and month_cost(db) >= limit


# Ocupa vaga: rodando, ou cancelada sem o fornecedor ter confirmado que parou.
_OCCUPIED = (SisgeoJob.status == RUNNING) | ((SisgeoJob.status == CANCELED) & SisgeoJob.external_ref.is_not(None))


# --------------------------------------------------------------------------- pedido

def available(db: Session, area_ha: float) -> bool:
    """A fila pode receber esta análise? Se não, a conferência segue no servidor Web com um motor leve."""
    return unavailable_reason(db, area_ha) is None


def unavailable_reason(db: Session, area_ha: float) -> str | None:
    """Por que a fila não recebe esta análise: "desligada", "area", "limite" (mês ou orçamento) ou "executor" (fora do ar)."""
    settings = get_settings()
    if get_executor() is None:
        return "desligada"
    if area_ha > settings.sisgeo_job_max_ha:
        return "area"
    if settings.sisgeo_jobs_monthly_limit > 0:
        used = db.scalar(select(func.count()).select_from(SisgeoJob).where(SisgeoJob.created_at >= _month_start(), SisgeoJob.attempts > 0))
        if used >= settings.sisgeo_jobs_monthly_limit:
            logger.warning("SiSGeo: limite mensal de %s análises atingido", settings.sisgeo_jobs_monthly_limit)
            return "limite"
    if _over_budget(db):
        logger.warning("SiSGeo: orçamento mensal de US$ %.2f atingido", settings.sisgeo_jobs_monthly_usd)
        return "limite"
    # Disjuntor: com falhas seguidas do executor, não faz o usuário esperar outra.
    recent = db.execute(select(SisgeoJob.status, SisgeoJob.error_code)
                        .where(SisgeoJob.status.in_((DONE, FAILED)), SisgeoJob.finished_at >= _now() - BREAKER_WINDOW)
                        .order_by(SisgeoJob.finished_at.desc()).limit(BREAKER_FAILURES)).all()
    if len(recent) == BREAKER_FAILURES and all(s == FAILED and code in INFRA_ERRORS for s, code in recent):
        logger.warning("SiSGeo: executor com falhas seguidas; conferência no servidor Web")
        return "executor"
    return None


def enqueue(db: Session, *, user_id: int, organization_id: int | None, geometry: dict[str, Any], area_ha: float, engine: int,
            sources: list[str] | None = None, profile: bool = False, org_limit: int = 0, user_limit: int = 0,
            owner_email: str | None = None, buildings: list[list[list[float]]] | None = None) -> SisgeoJob:
    """Grava o pedido. Se o mesmo pedido do usuário já está em andamento, devolve o que existe.

    org_limit e user_limit: análises por mês da conta e do usuário (0 = sem limite). buildings: contornos das construções do
    Google para os motores 7 e 8 (None = sem consulta)."""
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
    if org_limit > 0 and organization_id is not None and month_usage(db, organization_id=organization_id) >= org_limit:
        raise JobLimitError(f"Sua conta já usou as {org_limit} análises deste mês. A contagem recomeça no dia 1º. O mapa continua disponível.")
    if user_limit > 0 and month_usage(db, user_id=user_id) >= user_limit:
        raise JobLimitError(f"Você já usou as {user_limit} análises deste mês. A contagem recomeça no dia 1º. O mapa continua disponível.")
    job_id = uuid.uuid4().hex
    payload = contract.JobInput(job_id, geometry, engine, tuple(sources) if sources else None, profile).to_dict()
    if engine == 8:
        from app.services import area_analysis, area_seasons
        payload["seasons"] = area_seasons.pack(area_analysis.geometry_bounds(geometry))
    if buildings is not None and engine in (7, 8) and len(json.dumps(buildings)) <= MAX_BUILDINGS_BYTES:
        payload["buildings"] = buildings  # acima do limite a tarefa não cabe no Workflow: segue sem elas
    if owner_email:  # modo suporte: a análise fica com o usuário da organização, não com o super admin
        payload["owner_email"] = owner_email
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
    """Cancela uma análise em andamento. Devolve False se ela não existe, não é do usuário ou já terminou.

    Para o usuário vale na hora. A execução é interrompida no fornecedor; se ele não confirmar, o acompanhamento insiste."""
    if get_for_user(db, job_id, user_id) is None:
        return False
    changed = db.execute(update(SisgeoJob).where(SisgeoJob.id == job_id, SisgeoJob.status.in_(ACTIVE))
                         .values(status=CANCELED, finished_at=_now()).execution_options(synchronize_session=False)).rowcount
    db.commit()
    if not changed:
        return False
    ref, name, started_at = db.execute(select(SisgeoJob.external_ref, SisgeoJob.executor, SisgeoJob.started_at)
                                       .where(SisgeoJob.id == job_id)).one()
    db.commit()  # devolve a conexão antes de falar com o executor
    executor = get_executor()
    if ref and executor is not None and executor.name == name:
        if _stopped(executor, ref):
            _close_canceled(db, job_id, ref, _interrupted_cost(executor, started_at))
        else:
            _wake.set()
    return True


# --------------------------------------------------------------------------- acompanhamento

def _stopped(executor: Executor, ref: str) -> bool:
    try:
        return executor.cancel(ref)
    except Exception as exc:
        logger.warning("SiSGeo: o executor não confirmou o cancelamento de %s (%s); vou tentar de novo", ref, type(exc).__name__)
        return False


def _close_canceled(db: Session, job_id: str, ref: str, cost: float) -> None:
    """Registra que a execução parou e libera a vaga. A conferência da referência evita somar o custo duas vezes."""
    db.execute(update(SisgeoJob).where(SisgeoJob.id == job_id, SisgeoJob.status == CANCELED, SisgeoJob.external_ref == ref)
               .values(external_ref=None, cost_usd=SisgeoJob.cost_usd + cost).execution_options(synchronize_session=False))
    db.commit()


def _change(sessions, job_id: str, attempt: int, *, cost: float = 0.0, **values: Any) -> bool:
    if cost:
        values["cost_usd"] = SisgeoJob.cost_usd + cost
    with sessions() as db:
        changed = db.execute(update(SisgeoJob)
                             .where(SisgeoJob.id == job_id, SisgeoJob.status == RUNNING, SisgeoJob.attempts == attempt)
                             .values(**values).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return bool(changed)


def _minutes_left(spent_usd: float) -> float:
    """Quantos minutos ainda cabem no teto de custo da análise, contando o preço máximo do executor."""
    limit = get_settings().sisgeo_job_max_usd
    return float("inf") if limit <= 0 else max(limit - spent_usd, 0.0) / FLEX_MAX_USD_H * 60


def _attempt_failed(sessions, job_id: str, attempt: int, code: str, message: str | None = None, *, retryable: bool = True,
                    cost: float = 0.0) -> None:
    message = (message or MESSAGES.get(code) or "Não consegui concluir a análise agora.")[:300]
    values: dict[str, Any] = {"error_code": code[:40], "error_message": message, "external_ref": None}
    if retryable and attempt < _limit(get_settings().sisgeo_jobs_max_attempts):
        with sessions() as db:
            spent = float(db.scalar(select(SisgeoJob.cost_usd).where(SisgeoJob.id == job_id)) or 0) + cost
            retryable = not _over_budget(db) and _minutes_left(spent) >= 1
    else:
        retryable = False
    if retryable:
        values.update(status=QUEUED, next_attempt_at=_now() + timedelta(seconds=RETRY_BASE_S * 2 ** (attempt - 1)))
    else:
        values.update(status=FAILED, finished_at=_now())
    if _change(sessions, job_id, attempt, cost=cost, **values):
        logger.warning("SiSGeo: análise %s, tentativa %s: %s → %s", job_id, attempt, code, values["status"])


def _keep_confirm_base(sessions, job_id: str, base: Any) -> None:
    """A base 10 m da confirmação fica na memória do Web, como no motor 5 local; não vai para o banco nem para a tela."""
    if not base:
        return
    from app.services import area_check

    try:
        with sessions() as db:
            payload = db.scalar(select(SisgeoJob.payload).where(SisgeoJob.id == job_id))
        area_check.restore_confirm_base(json.loads(payload)["geometry"], base)
    except Exception:  # sem a base, a confirmação segue em 30 m
        logger.exception("SiSGeo: base 10 m da análise %s recusada", job_id)


def _finished(sessions, executor: Executor, job_id: str, attempt: int, raw: Any, started_at: datetime | None = None) -> None:
    try:
        output = contract.parse_output(raw, job_id)
    except contract.ContractError as exc:
        logger.warning("SiSGeo: resposta recusada da análise %s: %s", job_id, exc)
        return _attempt_failed(sessions, job_id, attempt, "resposta_invalida", cost=_interrupted_cost(executor, started_at))
    cost, metrics = _measured_cost(executor, output), output["metrics"]
    if output["status"] != "ok":
        error = output["error"]
        return _attempt_failed(sessions, job_id, attempt, error["code"], error["message"], retryable=error["retryable"], cost=cost)
    data = output["data"]
    base = data.pop("confirm_base", None)
    _keep_confirm_base(sessions, job_id, base)
    # O resultado completo fica em sisgeo_jobs.result. Esta linha permite conferir as fontes direto no log.
    logger.info("SiSGeo: análise %s concluída: %s %ss", job_id, contract.summary(data), metrics.get("elapsed_s"))
    done = _change(sessions, job_id, attempt, cost=cost, status=DONE, finished_at=_now(),
            result=json.dumps(data, ensure_ascii=False, allow_nan=False),
            engine_used=data["engine_version"], error_code=None, error_message=None,
            elapsed_s=_number(metrics.get("elapsed_s")), cpu_s=_number(metrics.get("cpu_s")), peak_mb=_number(metrics.get("peak_mb")),
            eecu_s=_number(data.get("eecu_s")), ai_cost_usd=_number((data.get("vision_ai") or {}).get("total_cost_usd")))
    if done:
        _keep_saved(sessions, job_id, data, base)


def _keep_saved(sessions, job_id: str, data: dict[str, Any], base: Any) -> None:
    """Guarda a análise no imóvel mesmo se a pessoa já fechou a página. Testes do administrador com outro motor ficam de fora."""
    from app.models.user import User
    from app.services import area_check, sisgeo_saved
    from app.services.area_records import Scope

    try:
        with sessions() as db:
            row = db.execute(select(SisgeoJob.payload, SisgeoJob.engine, SisgeoJob.organization_id, User.email)
                             .join(User, User.id == SisgeoJob.user_id).where(SisgeoJob.id == job_id)).first()
            if row is None or not row.payload or row.engine != area_check.default_engine():
                return
            payload = json.loads(row.payload)
            if not payload.get("sources"):
                sisgeo_saved.keep_review(db, Scope(row.organization_id, payload.get("owner_email") or row.email or ""), payload["geometry"], data, base)
    except Exception:
        logger.exception("SiSGeo: não consegui guardar a análise %s no imóvel", job_id)


def _submit(sessions, executor: Executor, job_id: str, attempt: int, payload: dict[str, Any]) -> None:
    """Envia a tentativa. A chave é sempre a mesma para a mesma tentativa: repetir o envio não cria outra execução."""
    try:
        ref = executor.submit(payload, f"{job_id}-{attempt}")
    except Exception as exc:
        logger.warning("SiSGeo: não consegui enviar a análise %s ao executor: %s", job_id, str(exc)[:200])
        return _attempt_failed(sessions, job_id, attempt, "executor_indisponivel")
    if _change(sessions, job_id, attempt, external_ref=ref):
        return
    # Cancelada enquanto era enviada: guarda a referência, para o cancelamento não se perder, e interrompe.
    with sessions() as db:
        db.execute(update(SisgeoJob).where(SisgeoJob.id == job_id, SisgeoJob.status == CANCELED, SisgeoJob.external_ref.is_(None))
                   .values(external_ref=ref).execution_options(synchronize_session=False))
        db.commit()
    if _stopped(executor, ref):
        with sessions() as db:
            _close_canceled(db, job_id, ref, 0.0)


def _follow(sessions, executor: Executor) -> None:
    now = _now()
    with sessions() as db:
        db.execute(update(SisgeoJob).where(SisgeoJob.status == QUEUED, SisgeoJob.created_at < now - MAX_WAIT)
                   .values(status=FAILED, finished_at=now, error_code="fila_expirada", error_message="A análise esperou demais na fila.")
                   .execution_options(synchronize_session=False))
        db.commit()
        rows = db.execute(select(SisgeoJob.id, SisgeoJob.status, SisgeoJob.attempts, SisgeoJob.external_ref, SisgeoJob.executor,
                                 SisgeoJob.started_at, SisgeoJob.deadline_at).where(_OCCUPIED)).all()
    for job_id, status, attempt, ref, name, started_at, deadline_at in rows:
        started_at, deadline_at = _aware(started_at), _aware(deadline_at)
        given_up = now > deadline_at + CANCEL_GRACE or name != executor.name
        if status == CANCELED:
            stopped = name == executor.name and _stopped(executor, ref)
            if stopped or given_up:
                if not stopped:
                    logger.error("SiSGeo: cancelamento da execução %s (%s) sem confirmação; confira no painel do fornecedor", ref, name)
                with sessions() as db:
                    _close_canceled(db, job_id, ref, _interrupted_cost(executor, started_at))
            continue
        if name != executor.name:  # o executor foi trocado com a análise no meio
            _attempt_failed(sessions, job_id, attempt, "executor_indisponivel")
            continue
        if not ref:
            if started_at < now - SUBMIT_GRACE:  # o servidor reiniciou no meio do envio: recupera a execução pela chave
                with sessions() as db:
                    payload = db.scalar(select(SisgeoJob.payload).where(SisgeoJob.id == job_id))
                _submit(sessions, executor, job_id, attempt, json.loads(payload))
            continue
        try:
            poll = executor.poll(ref)
        except Exception as exc:
            logger.warning("SiSGeo: não consegui consultar a análise %s: %s", job_id, str(exc)[:200])
            poll = None
        state = poll.state if poll else ""
        spent = _interrupted_cost(executor, started_at)
        if state == "terminou":
            _finished(sessions, executor, job_id, attempt, poll.output, started_at)
        elif state == "cancelado":
            _attempt_failed(sessions, job_id, attempt, "execucao_cancelada", retryable=False, cost=spent)
        elif state == "perdido":
            _attempt_failed(sessions, job_id, attempt, "executor_indisponivel", cost=spent)
        elif now > deadline_at and (_stopped(executor, ref) or given_up):  # só tenta de novo depois que a anterior parou
            _attempt_failed(sessions, job_id, attempt, "tempo_esgotado", cost=spent)


def claim_next(sessions, executor_name: str) -> tuple[str, int, dict[str, Any]] | None:
    """Reserva a próxima análise que cabe nos limites, sem nunca passar deles mesmo com duas instâncias do Web."""
    settings = get_settings()
    with sessions() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
        running = db.execute(select(SisgeoJob.user_id, SisgeoJob.organization_id).where(_OCCUPIED)).all()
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
        job.deadline_at = job.started_at + timedelta(minutes=min(_limit(settings.sisgeo_jobs_timeout_min), max(_minutes_left(float(job.cost_usd or 0)), 1)))
        claimed = (job.id, job.attempts, json.loads(job.payload))
        db.commit()
        return claimed


def tick(sessions, executor: Executor) -> int:
    """Uma passada: acompanha o que está rodando e envia o que cabe. Devolve quantas análises seguem em andamento."""
    _follow(sessions, executor)
    while claimed := claim_next(sessions, executor.name):
        _submit(sessions, executor, *claimed)
    with sessions() as db:
        return db.scalar(select(func.count()).select_from(SisgeoJob).where((SisgeoJob.status == QUEUED) | _OCCUPIED))


def purge(sessions) -> int:
    """Apaga o perímetro e o resultado das análises terminadas há mais de um dia."""
    with sessions() as db:
        count = db.execute(update(SisgeoJob)
                           .where(SisgeoJob.finished_at < _now() - KEEP_RESULT,
                                  SisgeoJob.payload.is_not(None) | SisgeoJob.result.is_not(None))
                           .values(payload=None, result=None).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return count


async def run_jobs_loop(idle_s: int = 30) -> None:
    """Acompanha a fila: com análise em andamento, no intervalo do executor; parada, acorda com um pedido novo ou a cada 30 s."""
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
            await asyncio.sleep(executor.poll_s)
            continue
        for _ in range(idle_s):
            if _wake.is_set():
                break
            await asyncio.sleep(1)
