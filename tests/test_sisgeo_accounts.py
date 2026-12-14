"""Liberar o SiSGeo para uma conta do SiSFarm, sem mexer no plano: abre só para ela, com as cotas de cliente, e dá para encerrar."""

import json

import pytest

from app.core.config import get_settings
from app.core.timezone import today_in_app_timezone
from app.models import Organization, OrganizationSubscription, SisgeoRelease, SubscriptionPlan, User
from app.models.audit_log import AuditLog
from app.services import sisgeo_access, user_access
from app.services.entitlements import compute_entitlements
from app.services.subscription_plans import SISGEO_MARKER
from app.web import routes
from tests.test_area_analysis import ADMIN, area_app  # noqa: F401  (fixture da página)

BOSS, WORKER, NEIGHBOR = "chefe@conta.example.test", "equipe@conta.example.test", "vizinho@conta.example.test"


@pytest.fixture
def acc(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(get_settings(), "sisgeo_release", "admin")
    db = next(area_app.app.dependency_overrides[routes.get_db]())
    db.add(SubscriptionPlan(id=1, code="basico", name="Básico", status="ativo", max_farms=2, modules_json=json.dumps([SISGEO_MARKER])))
    for oid, name, mail in ((2, "Fazenda Boa Vista", BOSS), (3, "Sítio Vizinho", NEIGHBOR)):
        db.add(Organization(id=oid, name=name, slug=f"org-{oid}"))
        db.add(User(id=oid * 10, organization_id=oid, email=mail, name=f"Dono {oid}", hashed_password="x", is_admin=True))
    db.add(User(id=21, organization_id=2, email=WORKER, name="Equipe", hashed_password="x"))
    db.commit()
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]

    def send(org=2, action="liberar", token=csrf):
        return area_app.post(f"/sisgeo/acessos/contas/{org}/{action}", data={"csrf_token": token})

    yield area_app, db, send
    db.close()


def _user(db, mail):
    db.expire_all()
    return db.query(User).filter(User.email == mail).one()


def test_release_opens_only_that_account_and_can_be_ended(acc):
    client, db, send = acc
    assert not sisgeo_access.open_to(_user(db, BOSS))
    out = send()
    assert out.status_code == 200, out.text
    assert [a["id"] for a in out.json()["accounts"]] == [2] and 2 not in [a["id"] for a in out.json()["account_options"]]
    assert send().status_code == 422  # não libera duas vezes
    boss = _user(db, BOSS)
    assert sisgeo_access.open_to(boss) and sisgeo_access.is_client(boss) and "sisgeo" not in user_access.soon_pages(boss)
    assert not sisgeo_access.open_to(_user(db, NEIGHBOR)) and "sisgeo" in user_access.soon_pages(_user(db, NEIGHBOR))

    client.post("/test-session", params={"email": BOSS})
    assert client.get("/sisgeo/clientes").status_code == 200
    assert client.get("/sisgeo/acessos").status_code in (302, 303)
    client.post("/test-session", params={"email": NEIGHBOR})
    assert client.get("/sisgeo").status_code in (302, 303)

    csrf = client.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    ended = send(action="encerrar", token=csrf)
    assert ended.status_code == 200 and ended.json()["accounts"] == []
    assert not sisgeo_access.open_to(_user(db, BOSS)) and send(action="encerrar", token=csrf).status_code == 422
    assert send(token=csrf).status_code == 200  # dá para liberar de novo; a anterior fica no histórico
    assert db.query(SisgeoRelease).count() == 2
    events = [e.event_type for e in db.query(AuditLog).order_by(AuditLog.id) if "sisgeo" in e.event_type]
    assert events == ["comercial.organizacao.liberar_sisgeo", "comercial.organizacao.encerrar_sisgeo", "comercial.organizacao.liberar_sisgeo"]


def test_plan_without_sisgeo_gets_only_the_module(acc, monkeypatch):
    _, db, send = acc
    from app.services import entitlements

    real = entitlements.organization_access
    monkeypatch.setattr(entitlements, "organization_access", lambda *a, **k: entitlements_access(real(*a, **k)))
    today = today_in_app_timezone()
    before = compute_entitlements(db, 2, today)
    assert before.plan_id == 1 and not before.module_allowed("plan.sisgeo")
    assert send().status_code == 200
    db.expire_all()
    after = compute_entitlements(db, 2, today)
    assert after.module_allowed("plan.sisgeo") and "plan.sisgeo" not in after.locked_modules
    assert after.modules - {"plan.sisgeo"} == before.modules and after.max_farms == before.max_farms == 2
    assert not compute_entitlements(db, 3, today).module_allowed("plan.sisgeo")
    assert sisgeo_access.can_open(db, _user(db, BOSS)) and not sisgeo_access.can_open(db, _user(db, WORKER))  # a página do usuário segue valendo
    assert db.query(OrganizationSubscription).count() == 0


def entitlements_access(status):
    status.has_access, status.source, status.plan_id = True, "assinatura", 1
    return status


def test_accounts_that_already_have_it_by_plan_are_not_offered(acc, monkeypatch):
    _, db, send = acc
    monkeypatch.setattr(get_settings(), "sisgeo_release", "todos")
    assert "pelo plano" in send().json()["message"] and db.query(SisgeoRelease).count() == 0


def test_only_the_super_admin_and_only_valid_accounts(acc):
    client, db, send = acc
    assert send(org=99).status_code == 422 and send(action="outra").status_code == 422
    db.get(Organization, 3).is_active = False
    db.commit()
    assert send(org=3).status_code == 422
    csrf = client.post("/test-session", params={"email": BOSS}).json()["csrf_token"]
    assert send(token=csrf).status_code == 403 and db.query(SisgeoRelease).count() == 0


def test_provisional_accesses_are_not_clients_because_of_the_release(acc):
    client, db, send = acc
    csrf = client.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    client.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Só SiSGeo", "email": "geo@conta.example.test"})
    assert send(org=1, token=csrf).status_code == 200
    assert not sisgeo_access.is_client(_user(db, "geo@conta.example.test"))
