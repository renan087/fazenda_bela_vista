"""Fila de análises do SiSGeo: estados, limites, tentativas, cancelamento, rotas e concorrência no PostgreSQL."""

import json
import os
import threading
import time
from datetime import timedelta

import pytest
from sqlalchemy import create_engine, text, update
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.config import get_settings
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, SisgeoJob, User
from app.services import area_check, sisgeo_executors, sisgeo_jobs as jobs
from app.services.sisgeo_executors import LocalExecutor, Poll
from sisgeo_worker import contract
from tests.test_area_analysis import ADMIN, SQUARE, area_app  # noqa: F401  (fixture da página)

DATA = {"engine_version": 5, "engine": {}, "suggestions": [], "eecu_s": 12.5, "vision_ai": {"total_cost_usd": 0.01}}


class FakeExecutor:
    name = "teste"

    def __init__(self):
        self.runs, self.keys, self.canceled, self.polls, self.broken = {}, [], [], {}, False

    def submit(self, payload, key):
        if self.broken:
            raise ConnectionError("fora do ar")
        ref = f"run-{len(self.keys)}"
        self.keys.append(key)
        self.runs[ref] = payload
        return ref

    def poll(self, ref):
        return self.polls.get(ref, Poll("rodando"))

    def cancel(self, ref):
        self.canceled.append(ref)

    def finish(self, ref, data=DATA, **changes):
        self.polls[ref] = Poll("terminou", {**contract.success(self.runs[ref]["job_id"], data, {"elapsed_s": 80, "cpu_s": 20, "peak_mb": 210}), **changes})

    def fail(self, ref, code, retryable):
        self.polls[ref] = Poll("terminou", contract.failure(self.runs[ref]["job_id"], code, "Mensagem.", retryable=retryable))


def _people(sessions):
    with sessions() as db:
        db.add_all([Organization(id=n, name=f"Org {n}", slug=f"org-{n}") for n in (1, 2, 3, 4)])
        db.flush()
        db.add_all([User(id=n * 10 + i, organization_id=n, email=f"u{n}{i}@x.test", name="U", hashed_password="x") for n in (1, 2, 3, 4) for i in (1, 2)])
        db.commit()


@pytest.fixture
def sessions():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    maker = sessionmaker(bind=engine)
    _people(maker)
    yield maker
    engine.dispose()


@pytest.fixture
def executor(monkeypatch):
    fake = FakeExecutor()
    monkeypatch.setattr(jobs, "get_executor", lambda: fake)
    return fake


def _ask(sessions, user=11, org=1, engine=5, shift=0):
    with sessions() as db:
        return jobs.enqueue(db, user_id=user, organization_id=org, geometry={**SQUARE, "n": shift}, area_ha=10, engine=engine).id


def _get(sessions, job_id):
    with sessions() as db:
        job = db.get(SisgeoJob, job_id)
        job.result, job.payload  # carrega os campos adiados
        db.expunge(job)
        return job


def _now_due(sessions):
    with sessions() as db:
        db.execute(update(SisgeoJob).values(next_attempt_at=jobs._now() - timedelta(seconds=1)))
        db.commit()


def test_job_goes_from_queue_to_result(sessions, executor):
    job_id = _ask(sessions)
    assert _get(sessions, job_id).status == "na_fila"
    assert jobs.tick(sessions, executor) == 1
    job = _get(sessions, job_id)
    assert (job.status, job.attempts, job.external_ref, executor.keys) == ("processando", 1, "run-0", [f"{job_id}-1"])
    executor.finish("run-0")
    assert jobs.tick(sessions, executor) == 0
    job = _get(sessions, job_id)
    assert job.status == "pronto" and json.loads(job.result) == DATA and job.finished_at
    assert (job.engine_used, job.elapsed_s, job.peak_mb, job.eecu_s, job.ai_cost_usd) == (5, 80, 210, 12.5, 0.01)


def test_same_request_is_not_queued_twice(sessions, executor):
    first = _ask(sessions)
    assert _ask(sessions) == first
    assert _ask(sessions, engine=4) != first and _ask(sessions, user=12) != first
    with sessions() as db:  # depois que o primeiro termina, o mesmo pedido vale de novo
        assert jobs.cancel(db, first, 11)
    assert _ask(sessions) != first


def test_pending_limit_per_user(sessions, executor):
    for n in range(jobs.MAX_PENDING_PER_USER):
        _ask(sessions, shift=n)
    with pytest.raises(jobs.JobLimitError):
        _ask(sessions, shift=99)


def test_concurrency_limits(sessions, executor, monkeypatch):
    for user, org in ((11, 1), (12, 1), (21, 2), (31, 3), (41, 4)):
        _ask(sessions, user=user, org=org)
    jobs.tick(sessions, executor)
    assert len(executor.runs) == 3  # global 3 e uma por organização
    with sessions() as db:
        orgs = [o for (o,) in db.query(SisgeoJob.organization_id).filter_by(status="processando")]
    assert sorted(orgs) == [1, 2, 3]
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_global", 10)
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_per_org", 2)
    jobs.tick(sessions, executor)
    assert len(executor.runs) == 5
    _ask(sessions, user=11, shift=7)  # o limite por usuário continua valendo
    jobs.tick(sessions, executor)
    assert len(executor.runs) == 5


def test_retry_with_backoff_until_the_limit(sessions, executor):
    job_id = _ask(sessions)
    for attempt in (1, 2, 3):
        jobs.tick(sessions, executor)
        ref = f"run-{attempt - 1}"
        executor.fail(ref, "falha_inesperada", True)
        jobs.tick(sessions, executor)
        job = _get(sessions, job_id)
        assert job.attempts == attempt and len(executor.keys) == attempt  # espera antes de tentar de novo
        _now_due(sessions)
    assert job.status == "erro" and job.error_code == "falha_inesperada" and len(set(executor.keys)) == 3
    assert jobs.tick(sessions, executor) == 0 and len(executor.keys) == 3


def test_error_that_cannot_be_retried_ends_at_once(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.fail("run-0", "analise_recusada", False)
    jobs.tick(sessions, executor)
    assert (_get(sessions, job_id).status, _get(sessions, job_id).attempts) == ("erro", 1)


@pytest.mark.parametrize("changes", [{"job_id": "outra"}, {"contract": 9}, {"status": "?"}, {"data": {}}, {"data": None}, {"metrics": None},
                                     {"data": {**DATA, "x": float("nan")}}])
def test_invalid_answer_is_refused(sessions, executor, changes):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.finish("run-0", **changes) if "data" not in changes else executor.finish("run-0", changes["data"])
    jobs.tick(sessions, executor)
    job = _get(sessions, job_id)
    assert job.status == "na_fila" and job.error_code == "resposta_invalida" and job.result is None


def test_timeout_cancels_the_run_and_retries(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    with sessions() as db:
        db.execute(update(SisgeoJob).values(deadline_at=jobs._now() - timedelta(seconds=1)))
        db.commit()
    jobs.tick(sessions, executor)
    assert executor.canceled == ["run-0"] and _get(sessions, job_id).error_code == "tempo_esgotado"


def test_lost_run_and_restart_before_submit_are_recovered(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.polls["run-0"] = Poll("perdido")
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "na_fila"
    _now_due(sessions)
    assert jobs.claim_next(sessions, "teste")[1] == 2  # o servidor caiu entre reservar e enviar
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "processando"  # ainda no prazo de envio
    with sessions() as db:
        db.execute(update(SisgeoJob).values(started_at=jobs._now() - timedelta(minutes=3)))
        db.commit()
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "na_fila"


def test_forgotten_request_does_not_run_hours_later(sessions, executor):
    job_id = _ask(sessions)
    with sessions() as db:
        db.execute(update(SisgeoJob).values(created_at=jobs._now() - timedelta(minutes=61)))
        db.commit()
    assert jobs.tick(sessions, executor) == 0 and executor.keys == []
    assert _get(sessions, job_id).error_code == "fila_expirada"


def test_poll_failure_keeps_waiting(sessions, executor, monkeypatch):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    monkeypatch.setattr(executor, "poll", lambda ref: (_ for _ in ()).throw(ConnectionError()))
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "processando"


def test_cancel_ignores_late_result_and_other_users(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    with sessions() as db:
        assert not jobs.cancel(db, job_id, 12)
        assert jobs.cancel(db, job_id, 11) and not jobs.cancel(db, job_id, 11)
    assert executor.canceled == ["run-0"]
    jobs._finished(sessions, job_id, 1, contract.success(job_id, DATA, {}))
    assert _get(sessions, job_id).status == "cancelado" and _get(sessions, job_id).result is None


def test_cancel_while_submitting(sessions, executor, monkeypatch):
    job_id = _ask(sessions)
    original = executor.submit

    def slow(payload, key):
        with sessions() as db:
            jobs.cancel(db, job_id, 11)
        return original(payload, key)

    monkeypatch.setattr(executor, "submit", slow)
    assert jobs.tick(sessions, executor) == 0
    assert executor.canceled == ["run-0"]


def test_breaker_budget_and_area_send_the_check_to_the_web(sessions, executor, monkeypatch):
    with sessions() as db:
        assert jobs.available(db, 100) and not jobs.available(db, 4_501)
    executor.broken = True
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_attempts", 1)
    for n in range(jobs.BREAKER_FAILURES):
        _ask(sessions, shift=n)
    jobs.tick(sessions, executor)
    with sessions() as db:
        assert not jobs.available(db, 100)
        db.execute(update(SisgeoJob).values(finished_at=jobs._now() - timedelta(minutes=11)))
        db.commit()
        assert jobs.available(db, 100)  # passado o intervalo, tenta o executor de novo
        monkeypatch.setattr(get_settings(), "sisgeo_jobs_monthly_limit", 3)
        assert not jobs.available(db, 100)


def test_purge_keeps_the_costs(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.finish("run-0")
    jobs.tick(sessions, executor)
    assert jobs.purge(sessions) == 0
    with sessions() as db:
        db.execute(update(SisgeoJob).values(finished_at=jobs._now() - timedelta(hours=25)))
        db.commit()
    assert jobs.purge(sessions) == 1 and jobs.purge(sessions) == 0
    job = _get(sessions, job_id)
    assert job.result is None and job.payload is None and job.eecu_s == 12.5


# --------------------------------------------------------------------------- rotas

@pytest.fixture
def queue_app(area_app, monkeypatch):  # noqa: F811
    fake = FakeExecutor()
    monkeypatch.setattr(jobs, "get_executor", lambda: fake)
    monkeypatch.setattr(sisgeo_executors, "get_executor", lambda: fake)
    calls = []
    monkeypatch.setattr(area_check, "check_land_use", lambda g, v=1, *a: calls.append(v) or {**DATA, "engine": {}, "engine_version": v})
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "5")
    dependency = area_app.app.dependency_overrides[get_db]

    def open_session():
        return next(dependency())

    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    form = {"csrf_token": csrf, "geometry": json.dumps(SQUARE)}
    return area_app, fake, calls, open_session, form


def test_routes_queue_wait_and_deliver(queue_app):
    app, fake, calls, sessions, form = queue_app
    answer = app.post("/analise-area/conferir", data=form)
    assert answer.status_code == 202 and calls == []
    url = f"/analise-area/conferencias/{answer.json()['data']['job']}"
    assert app.get(url).json()["data"] == {"status": "na_fila"}
    jobs.tick(sessions, fake)
    assert app.get(url).json()["data"]["status"] == "processando"
    fake.finish("run-0")
    jobs.tick(sessions, fake)
    assert app.get(url).json() == {"ok": True, "data": {"status": "pronto", "result": DATA}}


def test_routes_failure_uses_engine_4_never_5(queue_app):
    app, fake, calls, sessions, form = queue_app
    url = f"/analise-area/conferencias/{app.post('/analise-area/conferir', data=form).json()['data']['job']}"
    jobs.tick(sessions, fake)
    fake.fail("run-0", "analise_recusada", False)
    jobs.tick(sessions, fake)
    data = app.get(url).json()["data"]
    assert data["status"] == "erro" and data["reserva"] is True
    body = app.post("/analise-area/conferir", data={**form, "reserva": "1"}).json()["data"]
    assert calls == [4] and body["engine"] == {"reserva": True, "reserva_de": 5}


def test_routes_satellite_down_does_not_repeat_the_fallback(queue_app, monkeypatch):
    app, fake, _, sessions, form = queue_app
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_attempts", 1)
    url = f"/analise-area/conferencias/{app.post('/analise-area/conferir', data=form).json()['data']['job']}"
    jobs.tick(sessions, fake)
    fake.fail("run-0", "satelite_indisponivel", True)
    jobs.tick(sessions, fake)
    assert app.get(url).json()["data"] == {"status": "erro", "message": "Mensagem.", "reserva": False}


def test_routes_isolate_users_and_cancel(queue_app):
    app, fake, _, sessions, form = queue_app
    url = f"/analise-area/conferencias/{app.post('/analise-area/conferir', data=form).json()['data']['job']}"
    made = app.post("/analise-area/acessos/criar", data={"csrf_token": form["csrf_token"], "name": "Convidado", "email": "fila@exemplo.com"}).json()
    csrf = app.post("/test-session", params={"email": made["login"]}).json()["csrf_token"]
    assert app.get(url).status_code == 404
    assert app.post(f"{url}/cancelar", data={"csrf_token": csrf}).json()["data"]["canceled"] is False
    csrf = app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert app.post(f"{url}/cancelar", data={"csrf_token": csrf}).json()["data"]["canceled"] is True
    assert app.get(url).json()["data"]["status"] == "cancelado"


def test_routes_queue_turned_off_midway(queue_app, monkeypatch):
    app, _, calls, _, form = queue_app
    url = f"/analise-area/conferencias/{app.post('/analise-area/conferir', data=form).json()['data']['job']}"
    monkeypatch.setattr(sisgeo_executors, "get_executor", lambda: None)
    assert app.get(url).json()["data"]["reserva"] is True
    assert app.post("/analise-area/conferir", data=form).status_code == 200 and calls == [5]  # desligada: igual a antes


def test_queue_is_off_by_default_and_local_is_refused_in_production(monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "sisgeo_executor", type(settings).model_fields["sisgeo_executor"].default)
    assert sisgeo_executors.get_executor() is None
    monkeypatch.setattr(settings, "sisgeo_executor", "local")
    monkeypatch.setattr(settings, "environment", "development")
    assert sisgeo_executors.get_executor().name == "local"
    monkeypatch.setattr(settings, "environment", "production")
    assert sisgeo_executors.get_executor() is None
    monkeypatch.setattr(settings, "sisgeo_executor", "qualquer")
    assert sisgeo_executors.get_executor() is None


# --------------------------------------------------------------------------- executor local e PostgreSQL

def test_local_executor_runs_another_process():
    local = LocalExecutor()
    ref = local.submit({"contract": 99, "job_id": "t1"}, "t1-1")  # recusada pelo contrato: não chama o satélite
    end = time.monotonic() + 60
    while (poll := local.poll(ref)).state == "rodando" and time.monotonic() < end:
        time.sleep(0.1)
    assert poll.state == "terminou" and poll.output["error"]["code"] == "entrada_invalida"
    assert local.poll(ref).state == "perdido" and not local._runs


def test_local_executor_cancel(monkeypatch):
    local = LocalExecutor()
    ref = local.submit({"contract": 99, "job_id": "t1"}, "t1-1")
    process, folder = local._runs[ref]
    local.cancel(ref)
    assert process.poll() is not None and not folder.exists() and local.poll(ref).state == "perdido"


@pytest.fixture
def pg_sessions():
    """Banco de teste real, em um esquema próprio, para não mexer no dos testes do app mobile."""
    url = os.environ.get("SISFARM_TEST_PG_URL", "postgresql+psycopg://localhost/sisfarm_test")
    if not any(mark in url.rsplit("/", 1)[-1] for mark in ("test", "ci")):
        pytest.skip("SISFARM_TEST_PG_URL precisa apontar para um banco de teste.")
    admin = create_engine(url)
    try:
        with admin.begin() as conn:
            conn.execute(text("DROP SCHEMA IF EXISTS sisgeo_jobs_test CASCADE"))
            conn.execute(text("CREATE SCHEMA sisgeo_jobs_test"))
    except Exception as exc:  # pragma: no cover - depende do ambiente
        pytest.skip(f"PostgreSQL de teste indisponível: {exc.__class__.__name__}")
    engine = create_engine(url, pool_size=20, connect_args={"options": "-csearch_path=sisgeo_jobs_test"})
    Base.metadata.create_all(engine, tables=[t for t in Base.metadata.tables.values() if t.info.get("managed_by") != "alembic"])
    maker = sessionmaker(bind=engine)
    _people(maker)
    yield maker
    engine.dispose()
    with admin.begin() as conn:
        conn.execute(text("DROP SCHEMA sisgeo_jobs_test CASCADE"))
    admin.dispose()


def _together(count, action):
    barrier, out = threading.Barrier(count), []

    def run(n):
        barrier.wait()
        try:
            out.append(action(n))
        except Exception as exc:  # noqa: BLE001 - o teste confere o que voltou
            out.append(exc)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(count)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    return out


def test_postgres_repeated_clicks_create_one_job(pg_sessions, executor):
    assert len(set(_together(10, lambda n: _ask(pg_sessions)))) == 1


def test_postgres_instances_never_pass_the_limits(pg_sessions, executor, monkeypatch):
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_per_org", 2)
    for user, org in ((11, 1), (12, 1), (21, 2), (22, 2), (31, 3), (32, 3)):
        _ask(pg_sessions, user=user, org=org)
    claimed = [c for c in _together(12, lambda n: jobs.claim_next(pg_sessions, "teste")) if c]
    assert not [c for c in claimed if isinstance(c, Exception)]
    assert len(claimed) == 3 and len({c[0] for c in claimed}) == 3


def test_postgres_waiting_for_the_executor_holds_no_connection(pg_sessions, executor, monkeypatch):
    pool = pg_sessions.kw["bind"].pool
    seen = []
    for name in ("submit", "poll", "cancel"):
        original = getattr(executor, name)
        monkeypatch.setattr(executor, name, lambda *a, _o=original: seen.append(pool.checkedout()) or _o(*a))
    job_id = _ask(pg_sessions)
    jobs.tick(pg_sessions, executor)
    jobs.tick(pg_sessions, executor)
    with pg_sessions() as db:
        jobs.cancel(db, job_id, 11)
    assert seen == [0, 0, 0]


def test_postgres_deleting_the_user_removes_the_jobs(pg_sessions, executor):
    _ask(pg_sessions)
    with pg_sessions() as db:
        db.execute(text("DELETE FROM users WHERE id = 11"))
        db.commit()
        assert db.query(SisgeoJob).count() == 0
