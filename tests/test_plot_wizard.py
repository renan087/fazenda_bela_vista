import json
from types import SimpleNamespace

import pytest

from app.models.crop_season import CropSeason
from app.models.farm import Farm
from app.models.plot import Plot
from app.services.plot_wizard import (
    PLOT_COLORS,
    geometry_outside_farm,
    normalize_color,
    normalize_group,
    normalize_soil,
    pick_auto_color,
)
from tests.test_coffee_sales import env  # noqa: F401

FARM = {"type": "Polygon", "coordinates": [[[-40.0, -14.0], [-39.9, -14.0], [-39.9, -13.9], [-40.0, -13.9], [-40.0, -14.0]]]}
INSIDE = {"type": "Polygon", "coordinates": [[[-39.98, -13.98], [-39.95, -13.98], [-39.95, -13.95], [-39.98, -13.98]]]}
OUTSIDE = {"type": "Polygon", "coordinates": [[[-39.98, -13.98], [-39.85, -13.98], [-39.95, -13.95], [-39.98, -13.98]]]}
ON_EDGE = {"type": "Polygon", "coordinates": [[[-40.0, -13.98], [-39.95, -13.98], [-39.95, -13.95], [-40.0, -13.98]]]}


def test_geometry_must_stay_inside_farm_with_tolerance_on_the_edge():
    assert not geometry_outside_farm(json.dumps(INSIDE), json.dumps(FARM))
    assert geometry_outside_farm(json.dumps(OUTSIDE), json.dumps(FARM))
    assert not geometry_outside_farm(json.dumps(ON_EDGE), json.dumps(FARM))
    assert not geometry_outside_farm(json.dumps(OUTSIDE), None)  # fazenda sem perímetro: desenho livre


def test_auto_color_avoids_neighbors_and_spreads_usage():
    fills = [fill for _, _, fill in PLOT_COLORS]
    neighbor = SimpleNamespace(map_color=fills[0], boundary_geojson=json.dumps(INSIDE))
    far = SimpleNamespace(map_color=fills[1], boundary_geojson=json.dumps({"type": "Polygon", "coordinates": [[[-30, -10], [-29.9, -10], [-29.9, -9.9], [-30, -10]]]}))
    color = pick_auto_color([neighbor, far], json.dumps(INSIDE))
    assert color != fills[0]
    assert color == fills[2]  # primeira cor ainda não usada
    assert pick_auto_color([], None) == fills[0]

    # Mesmo depois de usar todas as 12 cores da paleta fixa, cores automáticas NUNCA repetem
    many_plots = [SimpleNamespace(map_color=f, boundary_geojson=None) for f in fills]
    seen = set(fills)
    for _ in range(25):
        next_color = pick_auto_color(many_plots, None)
        assert normalize_color(next_color) == next_color
        assert next_color not in seen
        seen.add(next_color)
        many_plots.append(SimpleNamespace(map_color=next_color, boundary_geojson=None))


def test_field_normalization():
    assert normalize_color("#AABBCC") == "#aabbcc"
    assert normalize_color("vermelho") is None
    assert normalize_group("  Gleba   Sul ") == "Gleba Sul"
    assert normalize_group("   ") is None
    assert normalize_soil("argiloso") == "argiloso"
    assert normalize_soil("pedra") is None


@pytest.fixture
def plot_env(env, monkeypatch):
    farm = env.db.query(Farm).get(env.scope["active_farm_id"])
    farm.boundary_geojson = json.dumps(FARM)
    env.db.commit()
    scope = {**env.scope, "context_farms": [farm]}
    monkeypatch.setattr(env.routes, "_global_scope_context", lambda *args, **kwargs: scope)
    monkeypatch.setattr(env.routes, "generate_plot_preview_image", lambda *args, **kwargs: None)
    monkeypatch.setattr(env.routes, "_maybe_record_plot_boundary_attachments", lambda *args, **kwargs: None)
    return SimpleNamespace(env=env, farm=farm)


def _create(plot_env, **overrides):
    fields = dict(
        csrf_token="x", name="Represa", area_hectares=5.4, farm_id=str(plot_env.farm.id), planting_date=None, plant_count=None,
        spacing_row_meters=None, spacing_plant_centimeters=None, estimated_yield_sacks=None, variety_id=None,
        centroid_lat=None, centroid_lng=None, boundary_geojson=json.dumps(INSIDE), boundary_geojson_file=None,
        irrigation_type="none", irrigation_line_count=None, irrigation_line_length_meters=None, drip_spacing_centimeters=None,
        drip_liters_per_hour=None, sprinkler_count=None, sprinkler_liters_per_hour=None, notes=None,
        map_color=None, color_mode="auto", group_name="Gleba Sul", soil_texture="argiloso", include_in_season="1", return_to=None,
        field_reference=None, new_variety_name=None, soil_report=None,
    )
    fields.update(overrides)
    return plot_env.env.routes.create_plot_action(plot_env.env.request("/setores"), db=plot_env.env.db, user=plot_env.env.user, **fields)


def test_create_plot_without_planting_gets_auto_color_group_soil_and_joins_active_season(plot_env):
    resp = _create(plot_env, area_hectares="5,4", field_reference="depois da represa", new_variety_name="Arara")
    assert resp.status_code == 303 and "/pronto" in resp.headers["location"]
    plot = plot_env.env.db.query(Plot).filter(Plot.name == "Represa").one()
    assert float(plot.area_hectares) == 5.4
    assert plot.field_reference == "depois da represa"
    assert plot.variety and plot.variety.name == "Arara"
    # Cultivar conhecida entra com as características de referência.
    assert plot.variety.species == "Arábica" and plot.variety.rust_resistance == "Resistente" and plot.variety.maturation_cycle == "Tardio"
    assert plot.plant_count == 0
    assert plot.map_color in {fill for _, _, fill in PLOT_COLORS}
    assert plot.group_name == "Gleba Sul"
    assert plot.soil_texture == "argiloso"
    season = plot_env.env.db.query(CropSeason).get(plot_env.env.scope["active_season_id"])
    assert plot in season.plots


def test_create_plot_outside_farm_is_blocked(plot_env):
    resp = _create(plot_env, name="Fora", boundary_geojson=json.dumps(OUTSIDE))
    assert resp.status_code == 303
    assert plot_env.env.db.query(Plot).filter(Plot.name == "Fora").count() == 0
    assert "perímetro da fazenda" in plot_env.env.session["flash"]["message"]


def test_manual_color_is_kept(plot_env):
    _create(plot_env, name="Colorido", color_mode="manual", map_color="#123456", include_in_season=None)
    assert plot_env.env.db.query(Plot).filter(Plot.name == "Colorido").one().map_color == "#123456"


def test_plots_page_renders_wizard_for_new_and_edit(plot_env):
    from fastapi import BackgroundTasks
    env = plot_env.env
    _create(plot_env, name="Editar", include_in_season=None)
    plot = env.db.query(Plot).filter(Plot.name == "Editar").one()
    for edit_id, label in ((None, "Criar setor"), (plot.id, "Salvar setor")):
        resp = env.routes.plots_page(env.request("/setores"), BackgroundTasks(), q=None, sort="name", edit_id=edit_id, plot_map=None,
                                     selected_farm_id=None, db=env.db, user=env.user, csrf_token="x")
        html = resp.body.decode("utf-8")
        assert resp.status_code == 200
        assert "data-plot-wizard" in html and label in html
        for piece in ("Referência no campo", "Resumo do setor", "Dica do Pezinho", "Desfazer", "Remover ponto", "Limpar", "Restaurar anterior",
                      "Sem perímetro", "Mês do plantio", "Entre plantas (m)", "Plantas contadas", "Produtividade esperada (sc/ha)",
                      "Sequeiro", "Gotejamento", "Aspersão", "Anexar laudo"):
            assert piece in html, piece
        for gone in ('name="centroid_lat" value="" class', "Latitude", "Longitude", "Produção estimada (sacas)", "Espaçamento entre plantas (cm)", "Data de plantio"):
            wizard = html[html.index('id="plots-form"'):html.index("</form>", html.index('id="plots-form"'))]
            assert gone not in wizard, gone
        assert 'class="pzw' not in html.split("data-plot-wizard")[0][-400:]


def test_auto_color_shown_in_browser_is_the_one_saved(plot_env):
    _create(plot_env, name="Automatica", map_color="#2dd4bf", color_mode="auto", include_in_season=None)
    assert plot_env.env.db.query(Plot).filter(Plot.name == "Automatica").one().map_color == "#2dd4bf"


def test_plot_done_page(plot_env):
    _create(plot_env, name="Pronto", include_in_season=None)
    plot = plot_env.env.db.query(Plot).filter(Plot.name == "Pronto").one()
    env = plot_env.env
    html = env.routes.plot_done_page(plot.id, env.request("/x?safra=Safra 2026/27"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Setor Pronto criado" in html and "Gerar recomendação de adubação" in html


def test_plot_area_exceeding_farm_area_is_blocked_and_large_area_with_thousands_is_accepted(plot_env):
    from app.models.farm import Farm

    env = plot_env.env
    farm = env.db.get(Farm, env.scope["active_farm_id"])
    farm.total_area = 100.0
    env.db.commit()

    blocked = _create(plot_env, name="Excedente", area_hectares="150,00", include_in_season=None)
    assert blocked.status_code == 303
    assert env.db.query(Plot).filter(Plot.name == "Excedente").count() == 0
    assert "não pode ser maior que a área da fazenda" in env.session["flash"]["message"]

    farm.total_area = 25000.0
    env.db.commit()

    ok = _create(
        plot_env,
        name="Fazenda Grande",
        area_hectares="12.500,50",
        plant_count="1.500",
        irrigation_type="gotejo",
        irrigation_line_count="1.200",
        irrigation_line_length_meters="1.050,25",
        include_in_season=None,
    )
    assert ok.status_code == 303
    created = env.db.query(Plot).filter(Plot.name == "Fazenda Grande").one()
    assert float(created.area_hectares) == 12500.5
    assert created.plant_count == 1500
    assert created.irrigation_line_count == 1200
    assert float(created.irrigation_line_length_meters) == 1050.25


def test_plot_edit_renders_attachments_clip_button_and_modal(plot_env):
    from fastapi import BackgroundTasks
    from app.models.plot_attachment import PlotAttachment

    _create(plot_env, name="Setor Com Anexos", include_in_season=None)
    env = plot_env.env
    plot = env.db.query(Plot).filter(Plot.name == "Setor Com Anexos").one()
    att = PlotAttachment(
        plot_id=plot.id,
        filename="laudo-solo-2026.pdf",
        content_type="application/pdf",
        file_data=b"%PDF-1.4 teste",
    )
    env.db.add(att)
    env.db.commit()
    env.db.refresh(att)

    html = env.routes.plots_page(
        env.request(f"/setores?edit_id={plot.id}"),
        BackgroundTasks(),
        edit_id=plot.id,
        db=env.db,
        user=env.user,
        csrf_token="tok",
    ).body.decode()

    assert "data-stw-attachments" not in html
    assert "stw-clip-btn has-files" in html
    assert 'data-stw-att-count>1<' in html
    assert "data-stw-att-dialog" in html
    assert "laudo-solo-2026.pdf" in html
    assert f"/setores/anexos/{att.id}" in html
    assert f"/setores/{plot.id}/anexos/{att.id}/excluir" in html
    assert "Ver 1 anexo salvo" in html


def test_known_cultivar_lookup_ignores_accents_case_and_hyphens():
    from app.services.varieties_overview import KNOWN_CULTIVARS, known_cultivar
    assert known_cultivar("catuai vermelho iac 99")["name"] == "Catuaí Vermelho IAC 99"
    assert known_cultivar("Catucaí Vermelho 785 15")["name"] == "Catucaí Vermelho 785-15"
    assert known_cultivar("Minha seleção") is None and known_cultivar("") is None
    names = [c["name"] for c in KNOWN_CULTIVARS]
    assert len(names) == len(set(names)) and sum(c["featured"] for c in KNOWN_CULTIVARS) == 9
    assert all(c["id"] == i for i, c in enumerate(KNOWN_CULTIVARS))
