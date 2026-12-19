"""Fila dos laudos em PDF da Análise de área.

O pedido só grava os dados e responde na hora. run_report_loop pega um pedido por vez (SISGEO_LAUDO_PARALELOS) e monta o
PDF em outro processo (sisgeo_worker.laudo), que sai ao terminar e devolve a memória. Assim 200 pedidos ao mesmo tempo
viram uma fila de alguns minutos, e não 200 PDFs disputando a memória do servidor Web.

Laudo grande vai ao Render Workflows (tarefa "laudo", SISGEO_LAUDO_WORKFLOW=1): imóvel acima de SISGEO_LAUDO_GRANDE_HA
(2.000 ha) ou fila com mais de SISGEO_LAUDO_GRANDE_FILA (10) pedidos esperando. O Workflow aceita só 4 MB por tarefa, por
isso os dados e o PDF passam pelo armazenamento de arquivos (R2) em endereços temporários. Se o Workflow falhar, a nova
tentativa é feita no próprio serviço.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from sqlalchemy import func, select, text, update
from sqlalchemy.orm import Session, undefer

from app.models.area_report_job import AreaReportJob

logger = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[2]

QUEUED, RUNNING, DONE, FAILED, CANCELED = "na_fila", "processando", "pronto", "erro", "cancelado"
ACTIVE = (QUEUED, RUNNING)
MAX_PENDING_PER_USER = 3
MAX_ATTEMPTS = 2  # uma nova tentativa sozinha quando o processo cai; depois, a pessoa decide
TIMEOUT = timedelta(minutes=4)  # o maior laudo medido leva menos de 10 s
MAX_WAIT = timedelta(hours=1)
KEEP = timedelta(hours=24)
DEFAULT_SECONDS = 20.0  # tempo de um laudo enquanto não há medidas
HIDDEN = ("DATABASE_URL", "DATABASE_URL_OVERRIDE", "SECRET_KEY", "RENDER_API_KEY")
_LOCK_KEY = 7_315_002
_wake = threading.Event()

FLEX_CPU_USD_H, FLEX_GB_USD_H = 0.20, 0.05  # Render Workflows, plano Flex (12/2026)
REMOTE_URL_S = 1800  # validade dos endereços temporários do R2
REMOTE_POLL_S = 2.0
GENERIC_ERROR = "A imagem de satélite não respondeu agora. Seus dados continuam guardados: é só tentar de novo, sem preencher nada."

STAGES = ("Preparando os dados", "Juntando as imagens de satélite", "Desenhando os mapas", "Montando as páginas", "Conferindo o PDF")
Runner = Callable[[Path, Path, Path, float], int]


class ReportQueueError(Exception):
    """Mensagem segura para mostrar ao usuário."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(value: datetime | None) -> datetime | None:
    return value if value is None or value.tzinfo else value.replace(tzinfo=timezone.utc)  # o SQLite devolve sem fuso


def _env_number(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, "").strip() or default)
    except ValueError:
        return default
    return value if value > 0 else default


def big_area_ha() -> float:
    return _env_number("SISGEO_LAUDO_GRANDE_HA", 2000)


def big_queue() -> int:
    return int(_env_number("SISGEO_LAUDO_GRANDE_FILA", 10))


def remote_slots() -> int:
    return min(int(_env_number("SISGEO_LAUDO_WORKFLOW_MAX", 3)), 10)


_warned: set[str] = set()


def _warn_once(message: str) -> None:
    if message not in _warned:
        _warned.add(message)
        logger.warning(message)


def workflow():
    """Executor do Render para os laudos grandes, ou None (desligado ou sem configuração)."""
    if os.getenv("SISGEO_LAUDO_WORKFLOW", "").strip().lower() not in ("1", "sim", "true", "on"):
        return None
    from app.core.config import get_settings
    from app.services import media_storage, sisgeo_executors

    settings = get_settings()
    token = (settings.render_api_key or "").strip()
    task = os.getenv("SISGEO_LAUDO_RENDER_TASK", "").strip() or f"{(settings.sisgeo_render_task or 'sisgeo-worker/analyze').split('/')[0]}/laudo"
    if not token or not media_storage.r2_configured():
        _warn_once("SISGEO_LAUDO_WORKFLOW precisa de RENDER_API_KEY e do armazenamento R2; laudos grandes seguem no próprio serviço")
        return None
    return sisgeo_executors._render(token, task)


class _Storage:
    """Arquivos temporários do laudo no R2. Os testes trocam por um de mentira."""

    def __init__(self) -> None:
        from app.core.config import get_settings
        from app.services import media_storage

        self._client, self._bucket = media_storage._client(), get_settings().r2_bucket_name
        self._prefix = (get_settings().media_key_prefix or "").strip("/")

    def key(self, name: str) -> str:
        return f"{self._prefix + '/' if self._prefix else ''}sisgeo/laudos-temp/{name}"

    def put(self, key: str, data: bytes) -> None:
        self._client.put_object(Bucket=self._bucket, Key=key, Body=data, ContentType="application/json")

    def get(self, key: str) -> bytes:
        return self._client.get_object(Bucket=self._bucket, Key=key)["Body"].read()

    def url(self, key: str, method: str) -> str:
        return self._client.generate_presigned_url(method, Params={"Bucket": self._bucket, "Key": key}, ExpiresIn=REMOTE_URL_S)

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=self._bucket, Key=key)


def parallel() -> int:
    try:
        return min(max(int(os.getenv("SISGEO_LAUDO_PARALELOS", "") or 1), 1), 4)
    except ValueError:
        return 1


# --------------------------------------------------------------------------- pedido

def enqueue(db: Session, *, user_id: int, organization_id: int | None, user_email: str, payload: dict[str, Any],
            property_name: str, area_ha: float | None = None) -> AreaReportJob:
    pending = db.scalar(select(func.count()).select_from(AreaReportJob)
                        .where(AreaReportJob.user_id == user_id, AreaReportJob.status.in_(ACTIVE)))
    if pending >= MAX_PENDING_PER_USER:
        raise ReportQueueError("Você já tem laudos na fila. Espere um ficar pronto e peça de novo.")
    job = AreaReportJob(id=uuid.uuid4().hex, organization_id=organization_id, user_id=user_id, user_email=user_email or "",
                        status=QUEUED, property_name=(property_name or "")[:200], area_ha=area_ha, attempts=0, progress=0, created_at=_now(),
                        payload=json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    db.add(job)
    db.commit()
    _wake.set()
    return job


def get_for_user(db: Session, job_id: str, user_id: int, *, with_pdf: bool = False) -> AreaReportJob | None:
    query = select(AreaReportJob).where(AreaReportJob.id == job_id, AreaReportJob.user_id == user_id)
    return db.scalar(query.options(undefer(AreaReportJob.pdf)) if with_pdf else query)


def cancel(db: Session, job_id: str, user_id: int) -> bool:
    """Só antes de começar a montar: depois disso, o laudo já tem número."""
    changed = db.execute(update(AreaReportJob).where(AreaReportJob.id == job_id, AreaReportJob.user_id == user_id,
                                                     AreaReportJob.status == QUEUED)
                         .values(status=CANCELED, finished_at=_now(), payload=None)
                         .execution_options(synchronize_session=False)).rowcount
    db.commit()
    return bool(changed)


def retry(db: Session, job_id: str, user_id: int) -> bool:
    """Volta para a fila com os mesmos dados (e o mesmo número, se já tinha), sem a pessoa preencher nada."""
    changed = db.execute(update(AreaReportJob).where(AreaReportJob.id == job_id, AreaReportJob.user_id == user_id,
                                                     AreaReportJob.status == FAILED, AreaReportJob.payload.is_not(None))
                         .values(status=QUEUED, attempts=0, created_at=_now(), finished_at=None, started_at=None, deadline_at=None,
                                 error_message=None, stage=None, progress=0)
                         .execution_options(synchronize_session=False)).rowcount
    db.commit()
    if changed:
        _wake.set()
    return bool(changed)


def _average_seconds(db: Session) -> float:
    rows = db.scalars(select(AreaReportJob.elapsed_s).where(AreaReportJob.status == DONE, AreaReportJob.elapsed_s.is_not(None))
                      .order_by(AreaReportJob.finished_at.desc()).limit(20)).all()
    return sum(rows) / len(rows) if rows else DEFAULT_SECONDS


def status(db: Session, job: AreaReportJob) -> dict[str, Any]:
    """O que a tela mostra: posição na fila, tempo estimado, etapa e, quando pronto, o número do laudo."""
    out: dict[str, Any] = {"id": job.id, "status": job.status, "imovel": job.property_name, "numero": job.number,
                           "etapa": job.stage, "progresso": int(job.progress or 0), "mensagem": job.error_message,
                           "salvo": job.saved_id, "imovel_id": job.property_id, "pode_tentar": False}
    average = _average_seconds(db)
    if job.status == QUEUED:
        ahead = db.scalar(select(func.count()).select_from(AreaReportJob).where(
            AreaReportJob.status == QUEUED,
            (AreaReportJob.created_at < job.created_at) | ((AreaReportJob.created_at == job.created_at) & (AreaReportJob.id < job.id))))
        running = db.scalar(select(func.count()).select_from(AreaReportJob).where(AreaReportJob.status == RUNNING))
        out["posicao"] = ahead + 1
        # Quem está na frente, mais o que roda agora, mais o próprio laudo, divididos pelos que montam ao mesmo tempo.
        out["estimativa_s"] = round((ahead + min(running, parallel()) * 0.5 + 1) * average / parallel())
    elif job.status == RUNNING:
        elapsed = (_now() - (_aware(job.started_at) or _now())).total_seconds()
        out["estimativa_s"] = round(max(average - elapsed, 5))
        if job.executor == "render":  # o Workflow não conta as etapas: estima pelo tempo
            out["progresso"] = max(out["progresso"], min(90, int(10 + 80 * elapsed / max(average, 1))))
            out["etapa"] = STAGES[min(len(STAGES) - 1, out["progresso"] * len(STAGES) // 100)]
    elif job.status == FAILED:
        out["pode_tentar"] = True
    return out


# --------------------------------------------------------------------------- montagem

def _subprocess_runner(source: Path, target: Path, stage: Path, timeout_s: float, on_tick: Callable[[], None] | None = None) -> int:
    env = {k: v for k, v in os.environ.items() if k not in HIDDEN}
    env.setdefault("OPENBLAS_NUM_THREADS", "1")
    process = subprocess.Popen([sys.executable, "-m", "sisgeo_worker.laudo", str(source), str(target), str(stage)],
                               cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + timeout_s
    while process.poll() is None:
        if time.monotonic() > deadline:
            process.kill()
            process.wait()
            raise TimeoutError
        if on_tick:
            on_tick()
        time.sleep(0.4)
    return process.returncode


def _change(sessions, job_id: str, attempt: int, **values: Any) -> bool:
    with sessions() as db:
        changed = db.execute(update(AreaReportJob).where(AreaReportJob.id == job_id, AreaReportJob.status == RUNNING,
                                                         AreaReportJob.attempts == attempt)
                             .values(**values).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return bool(changed)


def _fail(sessions, job_id: str, attempt: int, message: str | None = None, *, retryable: bool = True) -> None:
    if retryable and attempt < MAX_ATTEMPTS:
        _change(sessions, job_id, attempt, status=QUEUED, stage=None, progress=0, started_at=None)
    else:
        _change(sessions, job_id, attempt, status=FAILED, finished_at=_now(), error_message=(message or GENERIC_ERROR)[:300])


def _reserve_number(db: Session, job: AreaReportJob, summary: dict[str, Any]) -> dict[str, Any]:
    """Numera o laudo ao começar a montar (o número vai dentro do PDF). Uma nova tentativa usa o mesmo número."""
    from zoneinfo import ZoneInfo

    from app.services.asaas_environment import app_public_base
    from app.models.area_report import AreaReport
    from app.services import area_report

    report = db.get(AreaReport, job.report_id) if job.report_id else None
    if report is None:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY})
        now = datetime.now(ZoneInfo("America/Sao_Paulo"))
        sequence = (db.scalar(select(func.max(AreaReport.sequence)).where(AreaReport.year == now.year)) or 0) + 1
        code = area_report.new_code()
        while db.scalar(select(AreaReport.id).where(AreaReport.code == code)):
            code = area_report.new_code()
        # A página pública de verificação lê este resumo: o CPF e os registros do cadastro ficam só no PDF.
        stored = {k: v for k, v in summary.items() if k not in ("observacoes", "cadastro", "incra")}
        report = AreaReport(year=now.year, sequence=sequence, code=code, created_by=job.user_email, summary=stored,
                            created_at=now.replace(tzinfo=None))
        db.add(report)
        db.flush()
        job.report_id, job.number = report.id, report.number
    issued = report.created_at or datetime.now()
    return {"number": report.number, "code": report.code, "issued": issued.strftime("%d/%m/%Y"),
            "issued_long": area_report.date_long(issued),
            "month_label": f"{area_report.MONTHS[issued.month - 1].capitalize()} de {issued.year}",
            "verify_url": f"{app_public_base()}/laudo/{report.code}"}


def claim_next(sessions, executor: str = "site", *, remote_on: bool | None = None) -> str | None:
    """Reserva o próximo laudo. executor "site": o próprio serviço; "render": só o que é grande, na primeira tentativa.

    Com o Workflow ligado, o imóvel grande espera a vez dele no Render; se lá falhar, a nova tentativa fica aqui."""
    if remote_on is None:
        remote_on = workflow() is not None
    if executor == "render" and not remote_on:
        return None
    with sessions() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _LOCK_KEY + 1})
        running = db.scalar(select(func.count()).select_from(AreaReportJob)
                            .where(AreaReportJob.status == RUNNING, AreaReportJob.executor == executor))
        if running >= (remote_slots() if executor == "render" else parallel()):
            return None
        query = select(AreaReportJob).where(AreaReportJob.status == QUEUED)
        big = (AreaReportJob.area_ha > big_area_ha()) & (AreaReportJob.attempts == 0)
        if executor == "render":
            waiting = db.scalar(select(func.count()).select_from(AreaReportJob).where(AreaReportJob.status == QUEUED))
            query = query.where(AreaReportJob.attempts == 0)
            if waiting <= big_queue():
                query = query.where(big)
        elif remote_on:
            query = query.where(~big | AreaReportJob.area_ha.is_(None))
        job = db.scalar(query.order_by(AreaReportJob.created_at, AreaReportJob.id).limit(1).with_for_update(skip_locked=True))
        if job is None:
            return None
        job.status, job.attempts, job.executor = RUNNING, job.attempts + 1, executor
        job.started_at, job.stage, job.progress = _now(), "Preparando os dados", 2
        job.deadline_at = job.started_at + TIMEOUT
        db.commit()
        return job.id


def _prepare(sessions, job_id: str):
    """Dados do laudo reservado, com o número já guardado: (tentativa, dados, resumo, número) ou None."""
    from app.services import area_report

    with sessions() as db:
        job = db.scalar(select(AreaReportJob).where(AreaReportJob.id == job_id).options(undefer(AreaReportJob.payload)))
        if job is None or job.status != RUNNING or not job.payload:
            return None
        attempt, payload = job.attempts, json.loads(job.payload)
        try:
            summary = area_report.build_summary(payload)
            meta = _reserve_number(db, job, summary)
            db.commit()
        except (ValueError, area_report.AreaReportError) as exc:
            db.rollback()
            message = str(exc) if isinstance(exc, area_report.AreaReportError) else "Não consegui ler os dados do laudo. Refaça a análise."
            _fail(sessions, job_id, attempt, message, retryable=False)
            return None
    return attempt, payload, summary, meta


def process(sessions, job_id: str, runner: Runner | None = None) -> None:
    """Monta um laudo já reservado por claim_next: numera, roda o processo separado, guarda o PDF e o salva em Laudos."""
    prepared = _prepare(sessions, job_id)
    if prepared is None:
        return
    attempt, payload, summary, meta = prepared
    folder = Path(tempfile.mkdtemp(prefix="laudo-"))
    source, target, stage_file = folder / "entrada.json", folder / "laudo.pdf", folder / "etapa.json"
    started = time.monotonic()
    last_stage: list[Any] = [None]

    def tick() -> None:
        try:
            data = json.loads(stage_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if data != last_stage[0]:
            last_stage[0] = data
            _change(sessions, job_id, attempt, stage=str(data.get("stage") or "")[:60], progress=int(data.get("progress") or 0))

    try:
        source.write_text(json.dumps({"payload": payload, "summary": summary, "meta": meta}, ensure_ascii=False), encoding="utf-8")
        del payload
        try:
            if runner is None:
                code = _subprocess_runner(source, target, stage_file, TIMEOUT.total_seconds(), tick)
            else:
                code = runner(source, target, stage_file, TIMEOUT.total_seconds())
                tick()
        except TimeoutError:
            logger.warning("Laudo %s: tempo esgotado na tentativa %s", job_id, attempt)
            return _fail(sessions, job_id, attempt)
        except Exception:
            logger.exception("Laudo %s: o processo não começou", job_id)
            return _fail(sessions, job_id, attempt)
        if code != 0 or not target.exists():
            logger.warning("Laudo %s: o processo terminou com o código %s", job_id, code)
            return _fail(sessions, job_id, attempt)
        pdf = target.read_bytes()
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    _finish(sessions, job_id, attempt, pdf, summary, meta, round(time.monotonic() - started, 2))


def _remote_cost(metrics: Any) -> float:
    if not isinstance(metrics, dict):
        return 0.0
    num = lambda k: float(metrics.get(k) or 0) if isinstance(metrics.get(k), (int, float)) else 0.0  # noqa: E731
    return num("cpu_s") / 3600 * FLEX_CPU_USD_H + num("elapsed_s") / 3600 * num("peak_mb") / 1024 * FLEX_GB_USD_H


def process_remote(sessions, job_id: str, executor, storage=None) -> None:
    """Monta no Render Workflows: envia os dados ao R2, pede a tarefa "laudo", espera e busca o PDF no R2."""
    prepared = _prepare(sessions, job_id)
    if prepared is None:
        return
    attempt, payload, summary, meta = prepared
    started = time.monotonic()
    try:
        storage = storage or _Storage()
        source, target = storage.key(f"{job_id}-{attempt}.json"), storage.key(f"{job_id}-{attempt}.pdf")
        storage.put(source, json.dumps({"payload": payload, "summary": summary, "meta": meta}, ensure_ascii=False).encode())
        del payload
        ref = executor.submit({"contract": 1, "job_id": job_id, "input_url": storage.url(source, "get_object"),
                               "output_url": storage.url(target, "put_object")}, f"laudo-{job_id}-{attempt}")
    except Exception as exc:
        logger.warning("Laudo %s: não consegui enviar ao Workflow (%s); a nova tentativa fica no próprio serviço", job_id, type(exc).__name__)
        return _fail(sessions, job_id, attempt)
    _change(sessions, job_id, attempt, external_ref=str(ref)[:200], stage=STAGES[1], progress=10)
    deadline = time.monotonic() + TIMEOUT.total_seconds()
    try:
        while True:
            try:
                poll = executor.poll(ref)
            except Exception as exc:
                logger.warning("Laudo %s: não consegui consultar o Workflow (%s)", job_id, type(exc).__name__)
                poll = None
            state = poll.state if poll else ""
            if state == "terminou":
                output = poll.output if isinstance(poll.output, dict) else {}
                cost = _remote_cost(output.get("metrics"))
                if output.get("job_id") != job_id or output.get("status") != "ok":
                    error = output.get("error") if isinstance(output.get("error"), dict) else {}
                    logger.warning("Laudo %s: o Workflow devolveu erro %s (%s)", job_id, error.get("code") or "sem contrato", error.get("message"))
                    _change(sessions, job_id, attempt, cost_usd=AreaReportJob.cost_usd + cost)
                    return _fail(sessions, job_id, attempt, retryable=error.get("retryable", True) is not False)
                pdf = storage.get(target)
                if not pdf.startswith(b"%PDF"):
                    return _fail(sessions, job_id, attempt)
                _change(sessions, job_id, attempt, cost_usd=AreaReportJob.cost_usd + cost)
                return _finish(sessions, job_id, attempt, pdf, summary, meta, round(time.monotonic() - started, 2))
            if state in ("perdido", "cancelado"):
                return _fail(sessions, job_id, attempt)
            if time.monotonic() > deadline:
                try:
                    executor.cancel(ref)
                except Exception:
                    logger.warning("Laudo %s: o Workflow não confirmou o cancelamento de %s", job_id, ref)
                return _fail(sessions, job_id, attempt)
            time.sleep(REMOTE_POLL_S)
    except Exception:
        logger.exception("Laudo %s: falha ao buscar o PDF do Workflow", job_id)
        return _fail(sessions, job_id, attempt)
    finally:
        for key in (source, target):
            try:
                storage.delete(key)
            except Exception:
                pass  # some sozinho: a regra do R2 apaga a pasta temporária


def _finish(sessions, job_id: str, attempt: int, pdf: bytes, summary: dict[str, Any], meta: dict[str, Any], elapsed: float) -> None:
    from app.services import area_records, area_report
    from app.services.area_records import Scope

    name = f"laudo-{meta['number']}-{area_report.file_slug(summary['imovel'])}.pdf"
    saved_id = property_id = None
    with sessions() as db:
        job = db.scalar(select(AreaReportJob).where(AreaReportJob.id == job_id).options(undefer(AreaReportJob.payload)))
        if job is None or job.status != RUNNING or job.attempts != attempt:
            return
        payload = json.loads(job.payload or "{}")
        form = payload.get("form") or {}
        if form.get("salvar"):
            try:
                saved = area_records.store_report(db, Scope(job.organization_id, job.user_email), report_id=job.report_id,
                                                  number=meta["number"], summary=summary, form=form,
                                                  perimeter=payload.get("perimeter") or {}, pdf=pdf, file_name=name,
                                                  user_email=job.user_email)
                db.flush()
                saved_id, property_id = saved.id, saved.property_id
            except area_records.AreaRecordError as exc:
                db.rollback()
                return _fail(sessions, job_id, attempt, str(exc), retryable=False)
        job.status, job.finished_at, job.pdf, job.file_name = DONE, _now(), pdf, name
        job.saved_id, job.property_id, job.elapsed_s = saved_id, property_id, elapsed
        job.stage, job.progress, job.error_message, job.payload = "Pronto", 100, None, None
        db.commit()
    logger.info("Laudo %s (%s) pronto em %.1f s, %d KB", meta["number"], job_id, elapsed, len(pdf) // 1024)


def recover(sessions) -> None:
    """Pedido preso (servidor reiniciou no meio) volta para a fila; pedido esquecido na fila vira erro."""
    now = _now()
    with sessions() as db:
        stuck = db.execute(select(AreaReportJob.id, AreaReportJob.attempts, AreaReportJob.deadline_at)
                           .where(AreaReportJob.status == RUNNING)).all()
        db.execute(update(AreaReportJob).where(AreaReportJob.status == QUEUED, AreaReportJob.created_at < now - MAX_WAIT)
                   .values(status=FAILED, finished_at=now, error_message="O laudo esperou demais na fila. É só tentar de novo.")
                   .execution_options(synchronize_session=False))
        db.commit()
    for job_id, attempt, deadline in stuck:
        if deadline is None or _aware(deadline) + timedelta(minutes=1) < now:
            _fail(sessions, job_id, attempt)


def purge(sessions) -> int:
    """Apaga os dados e o PDF dos pedidos terminados há mais de um dia (o laudo salvo continua em Laudos)."""
    with sessions() as db:
        count = db.execute(update(AreaReportJob)
                           .where(AreaReportJob.finished_at < _now() - KEEP,
                                  AreaReportJob.payload.is_not(None) | AreaReportJob.pdf.is_not(None))
                           .values(payload=None, pdf=None).execution_options(synchronize_session=False)).rowcount
        db.commit()
    return count


def tick(sessions, runner: Runner | None = None, *, remote_on: bool | None = None) -> int:
    """Uma passada no próprio serviço: recupera presos e monta o que couber. Devolve quantos laudos foram montados."""
    recover(sessions)
    done = 0
    while job_id := claim_next(sessions, remote_on=remote_on):
        process(sessions, job_id, runner)
        done += 1
    return done


async def run_report_loop(idle_s: int = 30) -> None:
    from app.db.session import SessionLocal

    last_purge: datetime | None = None
    workers: set[asyncio.Task] = set()

    remote: set[asyncio.Task] = set()

    async def work() -> None:
        await asyncio.to_thread(tick, SessionLocal)

    while True:
        try:
            _wake.clear()
            workers = {w for w in workers if not w.done()}
            remote = {w for w in remote if not w.done()}
            executor = workflow()
            while executor is not None and (job_id := await asyncio.to_thread(claim_next, SessionLocal, "render", remote_on=True)):
                remote.add(asyncio.create_task(asyncio.to_thread(process_remote, SessionLocal, job_id, executor)))
            while len(workers) < parallel():
                workers.add(asyncio.create_task(work()))
            if last_purge is None or _now() - last_purge > timedelta(hours=1):
                await asyncio.to_thread(purge, SessionLocal)
                last_purge = _now()
        except Exception:
            logger.exception("Falha ao acompanhar a fila de laudos")
        for _ in range(5 if remote else idle_s):  # com laudo no Workflow, confere a fila mais vezes
            if _wake.is_set():
                break
            await asyncio.sleep(1)
