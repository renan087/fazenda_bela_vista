"""Ampliar para o SiSFarm: o acesso só do SiSGeo vira a conta própria do cliente, sem misturar dados com a do administrador."""

import json
from datetime import date, datetime, timedelta

import pytest

from app.core.config import get_settings
from app.core.timezone import today_in_app_timezone
from app.models import Organization, OrganizationAccessGrant, SubscriptionPlan, User
from app.models.area_record import AreaClient, AreaClientDocument, AreaPropertyDocument, AreaProperty, AreaSavedReport
from app.models.audit_log import AuditLog
from app.models.sisgeo_job import SisgeoJob
from app.services import sisgeo_access
from app.services.entitlements import compute_entitlements
from app.services.subscription_plans import SISGEO_MARKER
from app.services.user_preferences import merge_user_preferences
from app.web import routes
from tests.test_area_analysis import ADMIN, OTHER, SQUARE, area_app  # noqa: F401  (fixture da página)

GUEST = "geo@ampliar.example.test"


@pytest.fixture
def up(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(get_settings(), "sisgeo_release", "admin")
    db = next(area_app.app.dependency_overrides[routes.get_db]())
    db.add(SubscriptionPlan(id=1, code="completo", name="Completo", status="ativo", description="Tudo"))
    db.add(SubscriptionPlan(id=2, code="basico", name="Básico", status="ativo", modules_json=json.dumps([SISGEO_MARKER])))
    db.add(SubscriptionPlan(id=3, code="velho", name="Velho", status="arquivado"))
    db.commit()
    csrf = area_app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    made = area_app.post("/sisgeo/acessos/criar", data={"csrf_token": csrf, "name": "Marina Alves", "email": GUEST}).json()
    for owner, n in ((GUEST, 1), (GUEST.upper(), 2), (ADMIN, 3)):
        db.add(AreaClient(id=n, organization_id=1, name=f"Cliente {n}", created_by=owner))
        db.add(AreaProperty(id=n, organization_id=1, client_id=n, name=f"Sítio {n}", geometry=SQUARE, created_by=owner))
        db.add(AreaSavedReport(id=n, organization_id=1, property_id=n, pdf=b"%PDF", created_by=owner))
    db.add_all([AreaClientDocument(id=n, organization_id=1, client_id=n, content=b"x", created_by=owner) for owner, n in ((GUEST, 1), (GUEST, 2), (ADMIN, 3))])
    db.add_all([AreaPropertyDocument(id=n, organization_id=1, property_id=n, pdf_bytes=b"%PDF", uploaded_by="") for n in (1, 2, 3)])
    db.add(SisgeoJob(id="a" * 32, organization_id=1, user_id=made["id"], request_key="k", status="pronto", engine=6, payload="{}", area_ha=1, next_attempt_at=datetime(2026, 12, 13)))
    db.commit()

    def send(uid=None, **data):
        form = {"csrf_token": csrf, "farm": "Fazenda Santa Rita", "plan_id": "1", "start": "teste", **data}
        return area_app.post(f"/sisgeo/acessos/{uid or made['id']}/ampliar", data=form)

    yield area_app, db, made, send
    db.close()


def test_page_offers_active_plans_and_counts(up):
    client, _, _, _ = up
    page = client.get("/sisgeo/acessos").text
    assert "Completo" in page and "Básico" in page and "Velho" not in page
    data = json.loads(page.split('id="ac-data">')[1].split("</script>")[0])
    assert data["users"][0]["counts"] == {"imoveis": 2, "clientes": 2, "laudos": 2} and data["upgraded"] == []


def test_upgrade_moves_only_the_persons_records_to_a_new_account(up):
    _, db, made, send = up
    before = db.get(User, made["id"]).hashed_password
    out = send()
    assert out.status_code == 200, out.text
    body, today = out.json(), today_in_app_timezone()
    assert body["users"] == [] and body["upgraded"][0]["farm"] == "Fazenda Santa Rita" and body["upgraded"][0]["email"] == GUEST
    assert body["result"]["counts"] == {"imoveis": 2, "clientes": 2, "laudos": 2}
    assert body["result"]["until"] == (today + timedelta(days=14)).isoformat()

    db.expire_all()
    user = db.get(User, made["id"])
    org = db.get(Organization, user.organization_id)
    assert org.id != 1 and org.primary_user_id == user.id and org.is_active and user.is_admin
    assert user.email == GUEST and user.hashed_password == before
    for model in (AreaClient, AreaProperty, AreaSavedReport, AreaClientDocument, AreaPropertyDocument):
        assert [r.organization_id for r in db.query(model).order_by(model.id)] == [org.id, org.id, 1]
    assert db.query(SisgeoJob).one().organization_id == org.id
    grant = db.query(OrganizationAccessGrant).one()
    assert (grant.organization_id, grant.plan_id, grant.reason) == (org.id, 1, "teste_gratis") and grant.created_by_email == ADMIN
    assert compute_entitlements(db, org.id, today).billing_state == "teste"
    assert db.query(AuditLog).filter(AuditLog.event_type == "comercial.organizacao.ampliar_sisgeo").count() == 1
    assert send().status_code == 422  # já foi: não amplia duas vezes
    assert db.query(Organization).count() == 2


def test_upgraded_person_keeps_sisgeo_and_never_sees_the_admins_data(up):
    client, db, made, send = up
    assert send().status_code == 200
    db.expire_all()
    user = db.get(User, made["id"])
    assert not sisgeo_access.is_sisgeo_only(user) and sisgeo_access.can_open(db, user)
    assert sisgeo_access.needs_new_password(user)  # a senha provisória continua pedindo troca
    _, user.preferences_json = merge_user_preferences(user, {"density": "compact"})
    assert sisgeo_access.upgraded_on(user) and sisgeo_access.needs_new_password(user)
    db.commit()
    client.post("/test-session", params={"email": GUEST})
    page = client.get("/sisgeo/imoveis")
    assert page.status_code == 200 and "tio 1" in page.text and "tio 3" not in page.text
    assert client.get("/sisgeo/acessos").status_code in (302, 303)
    client.post("/test-session", params={"email": OTHER})
    assert client.get("/sisgeo").status_code in (302, 303)  # para os demais segue fechado


def test_chosen_date_uses_the_plan_and_a_plan_without_sisgeo_closes_it(up):
    _, db, made, send = up
    until = today_in_app_timezone() + timedelta(days=60)
    assert send(plan_id="2", start="data", until=until.isoformat()).status_code == 200
    db.expire_all()
    user, grant = db.get(User, made["id"]), db.query(OrganizationAccessGrant).one()
    assert grant.ends_on == until and grant.reason == "implantacao"
    assert not compute_entitlements(db, user.organization_id, today_in_app_timezone()).module_allowed("plan.sisgeo")
    assert not sisgeo_access.can_open(db, user)


@pytest.mark.parametrize("data,text", [
    ({"farm": " "}, "nome da fazenda"), ({"plan_id": ""}, "plano"), ({"plan_id": "3"}, "plano ativo"), ({"start": ""}, "começa"),
    ({"start": "data", "until": ""}, "até quando"), ({"start": "data", "until": "2020-01-01"}, "depois de hoje"),
    ({"start": "data", "until": (date.today() + timedelta(days=200)).isoformat()}, "até 90 dias"),
])
def test_invalid_choices_change_nothing(up, data, text):
    _, db, made, send = up
    out = send(**data)
    assert out.status_code == 422 and text in out.json()["message"]
    db.expire_all()
    assert db.query(Organization).count() == 1 and db.get(User, made["id"]).organization_id == 1


def test_only_super_admin_and_only_active_sisgeo_accesses(up):
    client, db, made, send = up
    assert send(uid=2).status_code == 422  # usuário comum da equipe não é acesso do SiSGeo
    db.get(User, made["id"]).is_active = False
    db.commit()
    assert "bloqueado" in send().json()["message"]
    csrf = client.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert send(csrf_token=csrf).status_code == 403
    assert db.query(Organization).count() == 1
