"""Liberação do SiSGeo para os clientes: chave geral, plano, página do usuário, cotas e teto de custo."""

import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import update

from app.core.access_pages import ACCESS_PROFILES, EDIT, NONE, VIEW, edit_code, expand_access_codes, page_for_path, view_code
from app.core.config import get_settings
from app.models import MonthlyUsage, SisgeoJob, SubscriptionPlan, User
from app.services import monthly_quotas, subscription_plans as plans, user_access
from app.services import sisgeo_jobs as jobs
from app.services.entitlements import Entitlements, plan_module_for_web_path
from app.web import routes
from tests.test_area_analysis import ADMIN, OTHER, SQUARE, area_app  # noqa: F401
from tests.test_entitlements import _run as run_plan_middleware
from tests.test_sisgeo_jobs import FakeExecutor, _ask, executor, queue_app, sessions  # noqa: F401
from tests.test_user_access import MEMBER, access_app  # noqa: F401


@pytest.fixture
def client_app(queue_app, monkeypatch):  # noqa: F811
    app, fake, calls, open_session, form = queue_app
    monkeypatch.setattr(get_settings(), "sisgeo_release", "todos")
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "6")
    csrf = app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    return app, fake, calls, open_session, {**form, "csrf_token": csrf}


def test_closed_by_default_and_typos_keep_it_closed(area_app, monkeypatch):  # noqa: F811
    assert type(get_settings())(_env_file=None).sisgeo_release == "admin"
    csrf = area_app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    for value in ("admin", "", "sim", "todo"):
        monkeypatch.setattr(get_settings(), "sisgeo_release", value)
        assert area_app.get("/sisgeo").status_code in (302, 303)
        assert area_app.post("/sisgeo/conferir", data={"csrf_token": csrf, "geometry": json.dumps(SQUARE)}).status_code == 403


def test_released_page_opens_without_the_access_manager(client_app):
    app = client_app[0]
    page = app.get("/sisgeo?mapa=1")
    assert page.status_code == 200 and "/sisgeo/acessos" not in page.text and "Em teste" not in page.text
    assert app.get("/sisgeo/acessos").status_code in (302, 303)


def test_client_always_goes_to_the_queue_and_cannot_choose_the_engine(client_app):
    app, fake, calls, open_session, form = client_app
    answer = app.post("/sisgeo/conferir", data={**form, "motor": "1", "fontes": "sem_ia", "diag": "1", "cache": "1"})
    assert answer.status_code == 202 and calls == []
    with open_session() as db:
        job = db.get(SisgeoJob, answer.json()["data"]["job"])
        assert json.loads(job.payload)["engine"] == 6 and job.user_id == 2


def test_backup_engine_needs_a_recent_failure_and_is_light(client_app):
    app, fake, calls, open_session, form = client_app
    assert app.post("/sisgeo/conferir", data={**form, "reserva": "1"}).status_code == 409 and calls == []
    app.post("/sisgeo/conferir", data=form)
    jobs.tick(open_session, fake)
    fake.fail("run-0", "analise_recusada", False)
    jobs.tick(open_session, fake)
    body = app.post("/sisgeo/conferir", data={**form, "reserva": "1"}).json()["data"]
    assert calls == [4] and body["engine"] == {"reserva": True, "reserva_de": 6}


def test_queue_off_uses_the_light_engine_one_at_a_time_with_quota(client_app, monkeypatch):
    app, _, calls, open_session, form = client_app
    monkeypatch.setattr(jobs, "get_executor", lambda: None)
    monkeypatch.setattr("app.services.sisgeo_executors.get_executor", lambda: None)
    monkeypatch.setattr(get_settings(), "sisgeo_org_monthly_limit", 2)
    routes._SISGEO_WEB_ENGINE.acquire()
    try:
        assert app.post("/sisgeo/conferir", data=form).status_code == 503
    finally:
        routes._SISGEO_WEB_ENGINE.release()
    assert [app.post("/sisgeo/conferir", data=form).status_code for _ in range(3)] == [200, 200, 429]
    assert calls == [4, 4]
    assert routes._SISGEO_WEB_ENGINE.acquire(blocking=False)  # a vaga volta mesmo quando a cota barra
    routes._SISGEO_WEB_ENGINE.release()


def test_budget_and_area_limits_never_fall_back_to_the_web(client_app, monkeypatch):
    app, _, calls, _, form = client_app
    monkeypatch.setattr(get_settings(), "sisgeo_job_max_ha", 1.0)
    assert app.post("/sisgeo/conferir", data=form).status_code == 422
    monkeypatch.setattr(get_settings(), "sisgeo_job_max_ha", 4500.0)
    monkeypatch.setattr(jobs, "unavailable_reason", lambda *a: "limite")
    for extra in ({}, {"reserva": "1"}):
        assert app.post("/sisgeo/conferir", data={**form, **extra}).status_code == 503
    assert calls == []


def test_light_queries_have_a_monthly_limit_per_account(client_app, monkeypatch):
    app, _, _, open_session, form = client_app
    monkeypatch.setattr(routes.area_analysis, "analyze_relief", lambda g: {"ok": 1})
    monkeypatch.setattr(get_settings(), "sisgeo_org_monthly_queries", 1)
    assert [app.post("/sisgeo/relevo", data=form).status_code for _ in range(2)] == [200, 429]
    with open_session() as db:
        assert db.query(MonthlyUsage).one().resource == monthly_quotas.SISGEO_QUERY
    form["csrf_token"] = app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    assert app.post("/sisgeo/relevo", data=form).status_code == 200  # o super admin não tem cota


@pytest.mark.parametrize("source,engine,expected", [("mapbiomas", "5", True), ("worldcover", "5", False), ("worldcover", "6", True)])
def test_review_of_the_esa_map_needs_engine_6(client_app, monkeypatch, source, engine, expected):
    app, _, _, _, form = client_app
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", engine)
    monkeypatch.setattr(routes.area_analysis, "analyze_land_use", lambda *a: {"source_key": source})
    assert app.post("/sisgeo/analisar", data=form).json()["data"]["can_review"] is expected


def test_plan_limit_wins_over_the_default(client_app, monkeypatch):
    app, _, _, _, form = client_app
    monkeypatch.setattr(routes, "_entitlements_for", lambda db, user: SimpleNamespace(max_sisgeo_per_month=7))
    assert routes._sisgeo_limits(None, SimpleNamespace(email=OTHER, organization_id=1)) == {"org_limit": 7, "user_limit": 20}
    assert routes._sisgeo_limits(None, SimpleNamespace(email=ADMIN, organization_id=1)) == {}


def test_monthly_quota_counts_by_account_and_user(sessions, executor):  # noqa: F811
    def ask(user, shift, **limits):
        with sessions() as db:
            return jobs.enqueue(db, user_id=user, organization_id=1, geometry={**SQUARE, "n": shift}, area_ha=100, engine=6, **limits).id

    first = ask(11, 1, org_limit=2, user_limit=1)
    assert ask(11, 1, org_limit=2, user_limit=1) == first  # clique repetido não gasta cota
    with pytest.raises(jobs.JobLimitError, match="Você já usou"):
        ask(11, 2, org_limit=2, user_limit=1)
    ask(12, 3, org_limit=2, user_limit=1)
    with pytest.raises(jobs.JobLimitError, match="Sua conta já usou"):
        ask(12, 4, org_limit=2, user_limit=9)


@pytest.mark.parametrize("status,attempts,counted", [("pronto", 1, 1), ("processando", 1, 1), ("cancelado", 1, 1), ("cancelado", 0, 0), ("erro", 3, 0)])
def test_failures_and_unstarted_cancels_do_not_count(sessions, executor, status, attempts, counted):  # noqa: F811
    _ask(sessions)
    with sessions() as db:
        db.execute(update(SisgeoJob).values(status=status, attempts=attempts))
        db.commit()
        assert jobs.month_usage(db, organization_id=1) == jobs.month_usage(db, user_id=11) == counted
        assert jobs.month_usage(db, organization_id=2) == 0


def test_cost_cap_shortens_the_deadline_and_stops_the_retries(sessions, executor, monkeypatch):  # noqa: F811
    settings = get_settings()
    monkeypatch.setattr(settings, "sisgeo_job_max_usd", 0.04)
    minutes = 0.04 / jobs.FLEX_MAX_USD_H * 60
    assert minutes < settings.sisgeo_jobs_timeout_min
    _ask(sessions)
    jobs.claim_next(sessions, "teste")
    with sessions() as db:
        job = db.query(SisgeoJob).one()
        assert job.deadline_at - job.started_at == pytest.approx(timedelta(minutes=minutes), abs=timedelta(seconds=1))
        jobs_id, attempt = job.id, job.attempts
    jobs._attempt_failed(sessions, jobs_id, attempt, "tempo_esgotado", cost=0.039)
    with sessions() as db:
        job = db.query(SisgeoJob).one()
        assert job.status == jobs.FAILED and job.attempts == 1


def test_plan_module_old_plans_include_it_and_new_ones_choose():
    old = SubscriptionPlan(name="Antigo", modules_json=json.dumps(["page.finance", "recursos:v1"]))
    new = SubscriptionPlan(name="Novo", modules_json=json.dumps(["page.finance", "recursos:v1", plans.SISGEO_MARKER]))
    assert "plan.sisgeo" in plans.plan_modules(old) and "plan.sisgeo" not in plans.plan_modules(new)
    assert plan_module_for_web_path("/sisgeo/imoveis") == "plan.sisgeo"
    assert not Entitlements(organization_id=1, modules=frozenset({"page.finance"})).module_allowed("plan.sisgeo")


def test_module_only_shows_to_clients_after_the_release(monkeypatch):
    plan = SubscriptionPlan(name="Antigo", modules_json=json.dumps(["page.finance", "recursos:v1"]))
    for value, shown in (("admin", False), ("todos", True)):
        monkeypatch.setattr(get_settings(), "sisgeo_release", value)
        assert ("plan.sisgeo" in dict(plans.public_plan_modules())) is shown
        assert ("plan.sisgeo" in plans.public_modules_of(plan)) is shown
        assert ("sisgeo" in user_access.soon_pages()) is not shown
        rule = routes.MENU_ITEM_VISIBILITY_RULES["pg_sisgeo"]
        assert rule(SimpleNamespace(email="cliente@x.test"), {view_code("sisgeo")}) is shown
        assert rule(SimpleNamespace(email="cliente@x.test"), set()) is False


def test_page_permission_by_role_and_profile():
    from app.core import permissions_catalog as perms

    assert page_for_path("/sisgeo/laudos/1/pdf") == "sisgeo"
    reader = expand_access_codes({perms.PAGE_PRODUCTIVE_UNIT})
    assert view_code("sisgeo") in reader and edit_code("sisgeo") not in reader
    assert view_code("sisgeo") not in expand_access_codes({perms.PAGE_FINANCE})
    levels = {p["key"]: p["levels"]["sisgeo"] for p in ACCESS_PROFILES}
    assert levels["agronomia"] == EDIT and set(levels.values()) <= {NONE, VIEW, EDIT}


def test_plan_lock_answers_in_json_for_the_sisgeo_screen(monkeypatch):
    no_module = Entitlements(organization_id=7, modules=frozenset({"page.productive_unit"}))
    page, _ = run_plan_middleware(monkeypatch, no_module, "/sisgeo")
    assert page.status_code == 303 and page.headers["location"] == "/planos-disponiveis?modulo=plan.sisgeo"
    answer, _ = run_plan_middleware(monkeypatch, no_module, "/sisgeo/conferir", "POST")
    assert answer.status_code == 403 and "plano" in json.loads(answer.body)["message"]
    late = Entitlements(organization_id=7, billing_state="restrito", days_overdue=12)
    answer, _ = run_plan_middleware(monkeypatch, late, "/sisgeo/conferir", "POST")
    assert answer.status_code == 403 and "modo consulta" in json.loads(answer.body)["message"]
    assert run_plan_middleware(monkeypatch, Entitlements(organization_id=7), "/sisgeo/conferir", "POST")[0].status_code == 200


def test_page_permission_blocks_by_user(access_app, monkeypatch):  # noqa: F811
    client, open_session = access_app
    monkeypatch.setattr(get_settings(), "sisgeo_release", "todos")
    csrf = client.post("/test-session", params={"email": MEMBER}).json()["csrf_token"]
    form = {"csrf_token": csrf, "mode": "desenho", "geometry": json.dumps(SQUARE)}

    def allow(level):
        with open_session() as db:
            state = user_access.default_access("encarregado")
            state["levels"] = {**state["levels"], "sisgeo": level}
            user_access.save_user_access(db, db.get(User, 2), state)
            db.commit()

    allow(NONE)
    assert client.get("/sisgeo/clientes").status_code == 303
    assert client.post("/sisgeo/perimetro", data=form).status_code == 403
    allow(VIEW)
    assert client.get("/sisgeo/clientes").status_code == 200
    denied = client.post("/sisgeo/perimetro", data=form)
    assert denied.status_code == 403 and "administrador da conta" in denied.json()["message"]
    allow(EDIT)
    assert client.post("/sisgeo/perimetro", data=form).status_code == 200


def test_old_address_leads_to_the_new_one_keeping_data_and_method():
    from app.main import app as full_app
    from tests.test_area_analysis import LocalTestClient

    web = LocalTestClient(full_app, follow_redirects=False)
    cases = {
        "/analise-area": "/sisgeo",
        "/analise-area/": "/sisgeo/",
        "/analise-area?imovel=7": "/sisgeo?imovel=7",
        "/analise-area/laudos/3/pdf?ver=1": "/sisgeo/laudos/3/pdf?ver=1",
    }
    for old, new in cases.items():
        answer = web.get(old)
        assert (answer.status_code, answer.headers["location"]) == (308, new)
    sent = web.post("/analise-area/salvar", data={"a": "1"})
    assert (sent.status_code, sent.headers["location"]) == (308, "/sisgeo/salvar")
