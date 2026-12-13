"""SiSFarm Pecuária — etapa 0: atividades da fazenda, alternador Agricultura ⇄ Pecuária e menu próprio."""

import json
from types import SimpleNamespace
from urllib.parse import urlsplit

from app.core.access_pages import page_for_path
from app.models.farm import Farm
from app.services import livestock
from app.services.entitlements import UNRESTRICTED, Entitlements, plan_module_for_web_path
from app.services.subscription_plans import PLAN_MODULE_CODES
from app.services.user_preferences import get_user_preferences, merge_user_preferences
from tests.test_coffee_sales import env  # noqa: F401


def _open_writes(env, monkeypatch):
    monkeypatch.setattr(env.routes, "_require_permission", lambda *a, **k: None)


def test_activities_parse_and_serialize():
    assert livestock.parse_activities(None) == ["agricultura"]
    assert livestock.parse_activities("pecuaria") == ["pecuaria"]
    assert livestock.parse_activities("pecuaria,agricultura,lixo") == ["agricultura", "pecuaria"]
    assert livestock.serialize_activities(["pecuaria", "agricultura"]) == "agricultura,pecuaria"
    assert livestock.serialize_activities(["outra"]) is None
    assert livestock.effective_area("pecuaria", True) == "pecuaria"
    assert livestock.effective_area("pecuaria", False) == "agricultura"
    assert livestock.effective_area(None, True) == "agricultura"


def test_system_area_preference_is_kept_and_validated():
    user = SimpleNamespace(preferences_json=None)
    assert get_user_preferences(user)["system_area"] == "agricultura"
    prefs, raw = merge_user_preferences(user, {"system_area": "pecuaria"})
    assert prefs["system_area"] == "pecuaria" and json.loads(raw)["system_area"] == "pecuaria"
    assert get_user_preferences(SimpleNamespace(preferences_json=raw))["system_area"] == "pecuaria"
    prefs, _ = merge_user_preferences(SimpleNamespace(preferences_json=raw), {"system_area": "suinos"})
    assert prefs["system_area"] == "agricultura"  # valor desconhecido volta ao padrão


def test_livestock_plan_module_and_paths():
    assert "plan.livestock" in PLAN_MODULE_CODES
    assert plan_module_for_web_path("/pecuaria") == "plan.livestock"
    assert page_for_path("/pecuaria") == "inicio"
    assert not Entitlements(organization_id=1, modules=frozenset({"page.finance"})).module_allowed("plan.livestock")


def test_farm_identity_saves_activities(env, monkeypatch):
    _open_writes(env, monkeypatch)
    farm = env.db.query(Farm).one()
    common = dict(csrf_token="x", name=farm.name, location_uf="MG", location_city="Patrocínio", total_area="100,00",
                  notes=None, db=env.db, user=env.user)
    resp = env.routes.update_farm_identity_action(
        farm.id, env.request(f"/fazendas/{farm.id}/identificacao"), activities=["agricultura", "pecuaria"], activities_sent="1", **common,
    )
    assert resp.status_code == 303
    env.db.refresh(farm)
    assert farm.activities == "agricultura,pecuaria"
    assert livestock.org_has_livestock(env.db, farm.organization_id) == bool(farm.organization_id)

    resp = env.routes.update_farm_identity_action(
        farm.id, env.request(f"/fazendas/{farm.id}/identificacao"), activities=None, activities_sent="1", **common,
    )
    assert "painel=identificacao" in resp.headers["location"]
    env.db.refresh(farm)
    assert farm.activities == "agricultura,pecuaria"  # nada marcado: não grava


def test_switch_area_requires_a_livestock_farm(env, monkeypatch):
    monkeypatch.setattr(env.routes, "_entitlements_for", lambda db, user: UNRESTRICTED)
    farm = env.db.query(Farm).one()
    farm.organization_id = farm.organization_id or env.user.organization_id
    env.db.commit()
    resp = env.routes.switch_system_area_action(env.request("/meu-perfil/area-sistema"), csrf_token="x", area="pecuaria", db=env.db, user=env.user)
    if not farm.organization_id:
        return
    assert resp.headers["location"] == f"/fazendas/{farm.id}?painel=identificacao"
    assert get_user_preferences(env.user)["system_area"] == "agricultura"

    farm.activities = "agricultura,pecuaria"
    env.db.commit()
    resp = env.routes.switch_system_area_action(env.request("/meu-perfil/area-sistema"), csrf_token="x", area="pecuaria", db=env.db, user=env.user)
    assert resp.headers["location"] == "/pecuaria"
    assert get_user_preferences(env.user)["system_area"] == "pecuaria"

    resp = env.routes.switch_system_area_action(env.request("/meu-perfil/area-sistema"), csrf_token="x", area="agricultura", db=env.db, user=env.user)
    assert resp.headers["location"] == "/dashboard"
    assert get_user_preferences(env.user)["system_area"] == "agricultura"


def test_livestock_home_renders_with_farms(env, monkeypatch):
    farm = env.db.query(Farm).one()
    farm.activities = "pecuaria"
    farm.organization_id = farm.organization_id or env.user.organization_id
    env.db.commit()
    base = env.routes._base_context

    def ctx(request, user, csrf_token, page, **kwargs):
        data = base(request, user, csrf_token, page, **kwargs)
        data.update(livestock_switcher=True, livestock_locked=False, system_area="pecuaria", menu_visibility={"pg_extrato": True})
        return data

    monkeypatch.setattr(env.routes, "_base_context", ctx)
    from app.web import livestock as web_livestock

    resp = web_livestock.livestock_home(env.request("/pecuaria"), db=env.db, user=env.user)
    html = resp.body.decode("utf-8")
    assert resp.status_code == 200
    assert "Início da Pecuária" in html and farm.name in html
    assert "Vamos montar o rebanho" in html


def _render_sidebar(env, **extra):
    from app.web.routes import templates

    user = SimpleNamespace(id=1, name="Renan", display_name="Renan", email="r@x.com", avatar_data=None)
    request = SimpleNamespace(url=urlsplit("http://x/pecuaria"), url_for=lambda name, path: f"/{name}/{path}")
    ctx = dict(request=request, user=user, page="livestock_home", csrf_token="t", plan_entitlements=UNRESTRICTED,
               menu_visibility={"pg_fazendas": True, "pg_equipe": True, "pg_extrato": True, "pg_estoque": True, "pg_mapa": True, "pg_lavoura": True},
               url_for=lambda name, path: f"/{name}/{path}")
    ctx.update(extra)
    return templates.env.get_template("partials/sidebar.html").render(**ctx)


def test_sidebar_switches_menu_by_area(env):
    pec = _render_sidebar(env, system_area="pecuaria", livestock_switcher=True, livestock_locked=False)
    assert "Rebanho" in pec and "Sanidade" in pec and "Compra e venda" in pec
    assert "Iguais nos dois lados" in pec and "Lavoura" not in pec
    assert 'href="/pecuaria" class="sf-brand"' in pec
    assert "Área do sistema" in pec and 'name="area" value="pecuaria"' in pec
    assert "images/areas/pecuaria.svg" in pec and "sf-areatag" in pec

    agro = _render_sidebar(env, system_area="agricultura", livestock_switcher=True, livestock_locked=False)
    assert "Lavoura" in agro and "Rebanho" not in agro
    assert 'href="/dashboard" class="sf-brand"' in agro and "Área do sistema" in agro

    plain = _render_sidebar(env)
    assert "Área do sistema" not in plain and "sf-areatag" not in plain and "Rebanho" not in plain

    locked = _render_sidebar(env, system_area="agricultura", livestock_switcher=True, livestock_locked=True)
    assert 'name="area" value="pecuaria"' not in locked


def test_switcher_always_shown_even_without_livestock_farm(env):
    ctx = env.routes._system_area_context(env.db, env.user, UNRESTRICTED)
    assert ctx["livestock_switcher"] is True
    assert ctx["livestock_available"] is False
    assert ctx["system_area"] == "agricultura"


def test_sidebar_has_its_own_sisgeo_button(env):
    for area in ("agricultura", "pecuaria"):
        on = _render_sidebar(env, system_area=area, page="area_analysis", menu_visibility={"pg_sisgeo": True, "pg_mapa": True, "pg_equipe": True})
        assert on.count('href="/sisgeo"') == 3  # menu aberto, recolhido e celular (não repete dentro de Propriedade)
        assert 'href="/sisgeo" class="sf-row is-active"' in on and "Análise por satélite" in on
        off = _render_sidebar(env, system_area=area, menu_visibility={"pg_mapa": True, "pg_equipe": True})
        assert 'href="/sisgeo"' not in off
