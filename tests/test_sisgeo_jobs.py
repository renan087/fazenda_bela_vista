"""Fila de análises do SiSGeo: estados, limites, tentativas, cancelamento, rotas e concorrência no PostgreSQL."""

import json
import os
import threading
import time
from datetime import timedelta

import httpx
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
    name, billed, poll_s = "teste", True, 1

    def __init__(self):
        self.runs, self.keys, self.canceled, self.polls, self.broken, self.stops = {}, [], [], {}, False, True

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
        if isinstance(self.stops, Exception):
            raise self.stops
        return self.stops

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
    assert executor.keys == [f"{job_id}-1"]
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "processando"  # ainda no prazo de envio
    with sessions() as db:
        db.execute(update(SisgeoJob).values(started_at=jobs._now() - timedelta(minutes=3)))
        db.commit()
    jobs.tick(sessions, executor)
    job = _get(sessions, job_id)  # reenvia com a mesma chave: o fornecedor devolve a execução que já existia
    assert (job.status, job.attempts, job.external_ref) == ("processando", 2, "run-1") and executor.keys[-1] == f"{job_id}-2"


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
    jobs._finished(sessions, executor, job_id, 1, contract.success(job_id, DATA, {}))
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


def _shift_times(sessions, **ago):
    with sessions() as db:
        db.execute(update(SisgeoJob).values(**{k: jobs._now() - v for k, v in ago.items()}))
        db.commit()


@pytest.mark.parametrize("stops", [False, ConnectionError("fora do ar")])
def test_cancel_insists_until_the_provider_confirms(sessions, executor, monkeypatch, stops):
    monkeypatch.setattr(get_settings(), "sisgeo_jobs_max_global", 1)
    job_id, other = _ask(sessions), _ask(sessions, user=21, org=2)
    jobs.tick(sessions, executor)
    executor.stops = stops
    with sessions() as db:
        assert jobs.cancel(db, job_id, 11)  # para o usuário, vale na hora
    assert jobs.tick(sessions, executor) == 2 and jobs.tick(sessions, executor) == 2  # continua acompanhando
    assert len(executor.canceled) == 3 and _get(sessions, job_id).external_ref == "run-0"
    assert _get(sessions, other).status == "na_fila"  # a vaga só abre quando a execução para de verdade
    _shift_times(sessions, started_at=timedelta(minutes=6))
    executor.stops = True
    jobs.tick(sessions, executor)
    job = _get(sessions, job_id)
    assert job.status == "cancelado" and job.external_ref is None and job.cost_usd == pytest.approx(0.04, abs=0.001)  # 6 min no teto do Flex
    assert _get(sessions, other).status == "processando"
    jobs.tick(sessions, executor)
    assert len(executor.canceled) == 4 and _get(sessions, job_id).cost_usd == job.cost_usd


def test_cancel_gives_up_after_the_provider_time_limit(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.stops = False
    with sessions() as db:
        jobs.cancel(db, job_id, 11)
    _shift_times(sessions, deadline_at=timedelta(minutes=6))
    assert jobs.tick(sessions, executor) == 0 and _get(sessions, job_id).external_ref is None


def test_timeout_only_retries_after_the_run_stopped(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.stops = False
    _shift_times(sessions, deadline_at=timedelta(seconds=1))
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "processando" and len(executor.runs) == 1
    executor.stops = True
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "na_fila"


def test_run_canceled_in_the_provider_panel_is_not_repeated(sessions, executor):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.polls["run-0"] = Poll("cancelado")
    assert jobs.tick(sessions, executor) == 0
    assert (_get(sessions, job_id).status, _get(sessions, job_id).error_code) == ("erro", "execucao_cancelada")


def test_changing_the_executor_does_not_ask_the_wrong_provider(sessions, executor, monkeypatch):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    other = FakeExecutor()
    other.name = "outro"
    monkeypatch.setattr(other, "poll", lambda ref: pytest.fail("consultou o fornecedor errado"))
    jobs.tick(sessions, other)
    assert _get(sessions, job_id).status == "na_fila"


def test_costs_add_up_and_stop_at_the_budget(sessions, executor, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "sisgeo_ee_usd_per_eecu_h", 0.40)
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.finish("run-0")
    jobs.tick(sessions, executor)
    expected = 20 / 3600 * 0.20 + 80 / 3600 * 210 / 1024 * 0.05 + 0.01 + 12.5 / 3600 * 0.40
    assert _get(sessions, job_id).cost_usd == pytest.approx(expected)
    with sessions() as db:
        assert jobs.month_cost(db) == pytest.approx(expected) and jobs.available(db, 10)
        monkeypatch.setattr(settings, "sisgeo_jobs_monthly_usd", 0.01)
        assert not jobs.available(db, 10)
        monkeypatch.setattr(settings, "sisgeo_jobs_monthly_usd", 0)
        assert jobs.available(db, 10)
    monkeypatch.setattr(settings, "sisgeo_jobs_monthly_usd", 0.01)  # estourou: uma falha não gera outra tentativa
    again = _ask(sessions, shift=1)
    jobs.tick(sessions, executor)
    executor.fail("run-1", "falha_inesperada", True)
    jobs.tick(sessions, executor)
    assert (_get(sessions, again).status, _get(sessions, again).attempts) == ("erro", 1)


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


def test_routes_only_the_admin_uses_the_queue_at_first(queue_app, monkeypatch):
    app, fake, calls, sessions, form = queue_app
    made = app.post("/analise-area/acessos/criar", data={"csrf_token": form["csrf_token"], "name": "Convidado", "email": "fila2@exemplo.com"}).json()
    form = {**form, "csrf_token": app.post("/test-session", params={"email": made["login"]}).json()["csrf_token"]}
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "4")
    assert app.post("/analise-area/conferir", data=form).status_code == 200 and calls == [4]
    monkeypatch.setattr(get_settings(), "sisgeo_queue_scope", "todos")
    assert app.post("/analise-area/conferir", data=form).status_code == 202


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
    monkeypatch.setattr(settings, "sisgeo_executor", "render")
    monkeypatch.setattr(settings, "render_api_key", "")
    assert sisgeo_executors.get_executor() is None  # sem a chave, a fila continua desligada
    monkeypatch.setattr(settings, "render_api_key", "rnd_teste")
    assert sisgeo_executors.get_executor().name == "render"
    assert settings.sisgeo_queue_scope == "admin"


# --------------------------------------------------------------------------- Render Workflows (API simulada)

class RenderApi:
    """Os quatro pedidos que o Web faz à API do Render, com os códigos da documentação."""

    def __init__(self):
        self.calls, self.answers, self.runs, self.keys = [], [], {}, {}

    def __call__(self, request):
        assert request.headers["authorization"] == "Bearer rnd_segredo"
        self.calls.append((request.method, request.url.path))
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            if answer:
                return httpx.Response(answer, json={"message": "erro"})
        if request.method == "POST":
            body = json.loads(request.content)
            assert body["task"] == "sisgeo-worker/analyze" and len(body["input"]) == 1
            ref = self.keys.setdefault(body["idempotencyKey"], f"trn-{len(self.keys)}")
            self.runs.setdefault(ref, {"id": ref, "status": "pending", "results": None, "input": body["input"]})
            return httpx.Response(202, json=self.runs[ref])
        run = self.runs.get(request.url.path.rsplit("/", 1)[-1])
        if run is None:
            return httpx.Response(404, json={"message": "not found"})
        if request.method == "DELETE":
            run["status"] = "canceled"
            return httpx.Response(204)
        return httpx.Response(200, json=run)


@pytest.fixture
def render(monkeypatch):
    monkeypatch.undo()  # libera o cliente HTTP bloqueado nos testes: aqui o transporte é simulado
    monkeypatch.setattr(sisgeo_executors.time, "sleep", lambda s: None)
    api = RenderApi()
    return api, sisgeo_executors.RenderExecutor("rnd_segredo", "sisgeo-worker/analyze", transport=httpx.MockTransport(api))


def test_render_run_from_start_to_result(render):
    api, executor = render
    ref = executor.submit({"job_id": "a"}, "a-1")
    assert executor.poll(ref) == Poll("rodando")
    api.runs[ref].update(status="completed", results=[{"job_id": "a"}])
    assert executor.poll(ref) == Poll("terminou", {"job_id": "a"})
    api.runs[ref].update(status="failed", results=None, error="out of memory")
    assert executor.poll(ref) == Poll("perdido") and executor.poll("trn-x") == Poll("perdido")
    api.runs[ref]["status"] = "canceled"
    assert executor.poll(ref) == Poll("cancelado")


def test_render_lost_answers_do_not_create_another_run(render):
    api, executor = render
    api.answers = [503, httpx.ReadTimeout("sem resposta"), None]
    assert executor.submit({"job_id": "a"}, "a-1") == "trn-0" == executor.submit({"job_id": "a"}, "a-1")
    assert len(api.runs) == 1
    api.answers = [401]
    with pytest.raises(httpx.HTTPStatusError):  # chave errada: não adianta insistir
        executor.submit({"job_id": "a"}, "a-2")
    api.answers = [500, 500, 500]
    with pytest.raises(RuntimeError):
        executor.submit({"job_id": "a"}, "a-2")


def test_render_cancel_is_confirmed(render):
    api, executor = render
    ref = executor.submit({"job_id": "a"}, "a-1")
    assert executor.cancel(ref) is True and api.calls[-2:] == [("DELETE", f"/v1/task-runs/{ref}"), ("GET", f"/v1/task-runs/{ref}")]
    assert executor.cancel("trn-x") is True  # não existe mais
    api.runs[ref]["status"] = "running"
    api.answers = [204]  # aceitou o pedido, mas ainda está rodando
    assert executor.cancel(ref) is False
    for code in (401, 429, 500):
        api.answers = [code]
        with pytest.raises(httpx.HTTPStatusError):
            executor.cancel(ref)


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
    executor.stops = True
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


def test_confirmation_keeps_the_10m_grid_of_the_executor(sessions, executor, monkeypatch):
    """O motor 5 roda em outra máquina: confirmar as sugestões tem de dar os mesmos hectares da prévia."""
    from app.services import area_analysis as aa, area_vision
    from sisgeo_worker import runner
    from tests.test_area_analysis import _fake_check

    _fake_check(monkeypatch)
    monkeypatch.setattr(area_vision, "analyze_cbers_vision", lambda *a, **k: {"status": "indisponivel", "available": False, "candidates": []})
    real = area_check._fetch_engine
    monkeypatch.setattr(area_check, "_fetch_engine", lambda *a, version=1, sources=frozenset(), **k: real(*a, version=1))
    area_check.clear_consolidated_cache()
    with sessions() as db:
        perimeter = aa.describe_perimeter(SQUARE, source="")
        job_id = jobs.enqueue(db, user_id=11, organization_id=1, geometry=perimeter["geometry"], area_ha=perimeter["area_ha"], engine=5).id
    jobs.tick(sessions, executor)
    output = json.loads(json.dumps(runner.run(executor.runs["run-0"])))
    assert output["status"] == "ok" and output["data"]["confirm_base"]
    area_check.clear_consolidated_cache()  # a memória do executor não existe no Web
    executor.polls["run-0"] = Poll("terminou", output)
    jobs.tick(sessions, executor)
    result = json.loads(_get(sessions, job_id).result)
    assert "confirm_base" not in result
    fixes = [{"geometry": s["geometry"], "to": s["to"], "reason": s["reason"]} for s in result["suggestions"] if s["confidence"] == "alta"]
    confirmed = aa.analyze_land_use(SQUARE, fixes)
    assert fixes and {c["key"]: c["hectares"] for c in confirmed["classes"]} == {c["key"]: c["hectares"] for c in result["consolidated"]["classes"]}
    area_check.clear_consolidated_cache()


@pytest.mark.parametrize("change", [{"key": "outro"}, {"map": "nada"}, {"map": None}])
def test_bad_confirmation_base_does_not_lose_the_result(sessions, executor, change):
    job_id = _ask(sessions)
    jobs.tick(sessions, executor)
    executor.finish("run-0", {**DATA, "confirm_base": {"key": "x", "map": "", **change}})
    jobs.tick(sessions, executor)
    assert _get(sessions, job_id).status == "pronto" and "confirm_base" not in _get(sessions, job_id).result
