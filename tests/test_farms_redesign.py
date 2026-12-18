import asyncio
import json
from datetime import date

from fastapi import BackgroundTasks
from sqlalchemy import inspect as sa_inspect

from app.models.farm import Farm
from app.models.farm_attachment import FarmAttachment
from app.models.farm_preview_cache import FarmPreviewCache
from app.models.farm_rain_settings import FarmRainSettings
from app.models.rainfall import RainfallRecord
from app.services.farm_preview_image import (
    farm_geojson_hash,
    farm_preview_fs_path,
    farm_preview_thumb_fs_path,
)
from tests.test_coffee_sales import env  # noqa: F401

SAMPLE_GEOJSON = json.dumps(
    {
        "type": "Polygon",
        "coordinates": [[[-40.84, -14.86], [-40.83, -14.86], [-40.83, -14.85], [-40.84, -14.86]]],
    }
)
SAMPLE_GEOJSON_2 = json.dumps(
    {
        "type": "Polygon",
        "coordinates": [[[-40.85, -14.87], [-40.82, -14.87], [-40.82, -14.84], [-40.85, -14.87]]],
    }
)


def test_farms_list_renders_redesign_metrics(env):
    farm = env.db.query(Farm).one()
    resp = env.routes.farms_page(env.request("/fazendas"), BackgroundTasks(), db=env.db, user=env.user, csrf_token="x")
    html = resp.body.decode("utf-8")
    assert resp.status_code == 200
    assert "Fazendas" in html
    assert "data-fm-list-page" in html
    assert farm.name in html
    assert f"/fazendas/{farm.id}" in html


def test_farms_legacy_edit_and_view_query_redirect(env):
    farm = env.db.query(Farm).one()
    r_view = env.routes.farms_page(
        env.request(f"/fazendas?edit_id={farm.id}&view=1"),
        BackgroundTasks(),
        edit_id=farm.id,
        view=1,
        db=env.db,
        user=env.user,
        csrf_token="x",
    )
    assert r_view.status_code == 303
    assert r_view.headers["location"] == f"/fazendas/{farm.id}"

    r_edit = env.routes.farms_page(
        env.request(f"/fazendas?edit_id={farm.id}"),
        BackgroundTasks(),
        edit_id=farm.id,
        db=env.db,
        user=env.user,
        csrf_token="x",
    )
    assert r_edit.status_code == 303
    assert r_edit.headers["location"] == f"/fazendas/{farm.id}/editar"


def test_new_farm_wizard_renders_approved_copy_and_steps(env):
    resp = env.routes.new_farm_page(env.request("/fazendas/nova"), db=env.db, user=env.user, csrf_token="x")
    html = resp.body.decode("utf-8")
    assert resp.status_code == 200
    assert "data-fm-wizard" in html
    assert "Tem o número do CAR?" in html
    for step in ("Identificação", "Perímetro", "Conferir"):
        assert step in html
    for option in ("car", "draw", "file", "later"):
        assert f'data-fz-popt="{option}"' in html
    assert "Salvar fazenda" in html
    assert "Nada é gravado até você clicar em Salvar fazenda." in html


def test_farm_detail_all_tabs_and_visual_fixes(env):
    farm = env.db.query(Farm).one()
    farm.car_registration_number = "BA-2925006-E817CC3F22DB437C871E523B4E664CAA"
    farm.boundary_geojson = SAMPLE_GEOJSON
    env.db.commit()

    for tab in ("resumo", "territorio", "documentos", "agronomia", "visao", "setores", "safras"):
        resp = env.routes.farm_detail_page(
            farm.id,
            env.request(f"/fazendas/{farm.id}?aba={tab}"),
            BackgroundTasks(),
            aba=tab,
            db=env.db,
            user=env.user,
            csrf_token="x",
        )
        assert resp.status_code == 200
        html = resp.body.decode("utf-8")
        assert farm.name in html
        for label in ("Resumo", "Território", "Documentos e CAR", "Agronomia"):
            assert f">{label}" in html
        assert "Cadastro Ambiental Rural (CAR)" in html
        assert "Para completar o cadastro" in html or "Tudo em dia" in html
        expected = {"visao": "resumo", "setores": "resumo", "safras": "resumo"}.get(tab, tab)
        assert f'data-active-tab="{expected}"' in html

    # A antiga aba de chuva agora vive em Clima e Água
    rain = env.routes.farm_detail_page(
        farm.id, env.request(f"/fazendas/{farm.id}?aba=chuva"), BackgroundTasks(), aba="chuva",
        db=env.db, user=env.user, csrf_token="x",
    )
    assert rain.status_code == 303 and rain.headers["location"] == "/clima-agua"

    # O endereço de edição antigo abre o painel certo da ficha
    for passo, target in ((1, "?painel=identificacao"), (2, "?aba=territorio&painel=perimetro"), (3, "?aba=documentos&painel=registros")):
        edit_resp = env.routes.edit_farm_page(
            farm.id, env.request(f"/fazendas/{farm.id}/editar"), BackgroundTasks(), passo=passo,
            db=env.db, user=env.user, csrf_token="x",
        )
        assert edit_resp.status_code == 303
        assert edit_resp.headers["location"] == f"/fazendas/{farm.id}{target}"


def test_deferred_attachment_skips_binary_on_list_and_serves_download(env):
    farm = env.db.query(Farm).one()
    payload = b"%PDF-1.4 exemplo-anexo-fazenda-sisfarm"
    att = FarmAttachment(
        farm_id=farm.id,
        filename="car_fazenda.pdf",
        content_type="application/pdf",
        file_data=payload,
    )
    env.db.add(att)
    env.db.commit()
    att_id = att.id
    env.db.expire_all()

    # Listagem e ficha não devem carregar file_data
    resp_list = env.routes.farms_page(env.request("/fazendas"), BackgroundTasks(), db=env.db, user=env.user, csrf_token="x")
    assert resp_list.status_code == 200
    loaded_att = env.db.query(FarmAttachment).filter_by(id=att_id).one()
    assert "file_data" in sa_inspect(loaded_att).unloaded

    # Download/visualização carrega sob demanda e devolve bytes exatos
    resp_dl = env.routes.open_farm_attachment(att_id, env.request(f"/fazendas/anexos/{att_id}"), db=env.db, user=env.user)
    assert resp_dl.status_code == 200
    assert resp_dl.body == payload
    assert resp_dl.media_type == "application/pdf"


def test_edit_farm_skips_preview_regen_when_geometry_unchanged_and_queues_on_change(env, monkeypatch):
    farm = env.db.query(Farm).one()
    farm.boundary_geojson = SAMPLE_GEOJSON
    geo_hash = farm_geojson_hash(SAMPLE_GEOJSON)
    env.db.add(
        FarmPreviewCache(
            farm_id=farm.id,
            geojson_hash=geo_hash,
            preview_png=b"\x89PNG\r\n\x1a\nfull",
            thumb_jpg=b"\xff\xd8\xffthumb",
        )
    )
    env.db.commit()

    async def no_attachments(_req):
        return []

    monkeypatch.setattr(env.routes, "_request_attachments", no_attachments)

    # 1. Edição apenas de dados cadastrais (sem alterar mapa) -> NÃO agenda geração de preview
    resp_meta = asyncio.run(
        env.routes.update_farm_action(
            farm.id,
            env.request(f"/fazendas/{farm.id}/editar"),
            csrf_token="x",
            name=farm.name,
            location=farm.location,
            total_area=float(farm.total_area),
            car_registration_number=None,
            ccir_number="950.123.456.789-0",
            itr_registration_number="D.445.8ZN-M",
            property_registration_number=None,
            registry_office=None,
            boundary_geojson="",
            boundary_geojson_file=None,
            notes="Observação atualizada",
            db=env.db,
            user=env.user,
        )
    )
    assert resp_meta.status_code == 303
    assert resp_meta.headers["location"] == f"/fazendas/{farm.id}"
    assert resp_meta.background is None
    env.db.refresh(farm)
    assert farm.itr_registration_number == "D.445.8ZN-M"

    # 2. Edição alterando geometria -> agenda em background (não bloqueia a requisição)
    resp_geo = asyncio.run(
        env.routes.update_farm_action(
            farm.id,
            env.request(f"/fazendas/{farm.id}/editar"),
            csrf_token="x",
            name=farm.name,
            location=farm.location,
            total_area=float(farm.total_area),
            car_registration_number=None,
            ccir_number=None,
            itr_registration_number=None,
            property_registration_number=None,
            registry_office=None,
            boundary_geojson=SAMPLE_GEOJSON_2,
            boundary_geojson_file=None,
            notes=None,
            db=env.db,
            user=env.user,
        )
    )
    assert resp_geo.status_code == 303
    assert resp_geo.background is not None


def test_preview_persists_in_db_and_restores_after_ephemeral_disk_wipe(env):
    farm = env.db.query(Farm).one()
    farm.boundary_geojson = SAMPLE_GEOJSON
    geo_hash = farm_geojson_hash(SAMPLE_GEOJSON)
    png_bytes = b"\x89PNG\r\n\x1a\nfull-preview"
    jpg_bytes = b"\xff\xd8\xffthumb-preview"
    env.db.add(
        FarmPreviewCache(
            farm_id=farm.id,
            geojson_hash=geo_hash,
            preview_png=png_bytes,
            thumb_jpg=jpg_bytes,
        )
    )
    env.db.commit()

    # Simula redeploy no Render apagando arquivos locais
    farm_preview_fs_path(farm.id).unlink(missing_ok=True)
    farm_preview_thumb_fs_path(farm.id).unlink(missing_ok=True)

    bg = BackgroundTasks()
    resp_list = env.routes.farms_page(env.request("/fazendas"), bg, db=env.db, user=env.user, csrf_token="x")
    assert resp_list.status_code == 200
    assert len(bg.tasks) == 0  # Não dispara Pillow porque já existe no PostgreSQL!
    assert f"/fazendas/{farm.id}/preview-thumb.jpg?v={geo_hash}" in resp_list.body.decode("utf-8")

    # Endpoints servem e reidratam o disco automaticamente
    r_thumb = env.routes.farm_preview_thumb_image(farm.id, db=env.db, user=env.user)
    r_full = env.routes.farm_preview_full_image(farm.id, db=env.db, user=env.user)
    assert r_thumb.body == jpg_bytes
    assert r_full.body == png_bytes

    # Limpa arquivos de teste gerados no disco
    farm_preview_fs_path(farm.id).unlink(missing_ok=True)
    farm_preview_thumb_fs_path(farm.id).unlink(missing_ok=True)


def test_farm_detail_rainfall_uses_sql_aggregate_without_loading_history(env):
    farm = env.db.query(Farm).one()
    today = env.routes.today_in_app_timezone()
    env.db.add_all(
        [
            RainfallRecord(farm_id=farm.id, rainfall_date=date(today.year, today.month, 1), millimeters=25.0),
            RainfallRecord(farm_id=farm.id, rainfall_date=date(today.year - 1, 1, 15), millimeters=100.0),
        ]
    )
    env.db.commit()
    env.db.expire_all()

    resp = env.routes.farm_detail_page(
        farm.id,
        env.request(f"/fazendas/{farm.id}?aba=visao"),
        BackgroundTasks(),
        aba="visao",
        db=env.db,
        user=env.user,
        csrf_token="x",
    )
    assert resp.status_code == 200
    html = resp.body.decode("utf-8")
    assert "25 mm no mês" in html
    assert "rainfalls" in sa_inspect(farm).unloaded


def test_farm_detail_rain_settings_save(env, monkeypatch):
    farm = env.db.query(Farm).one()
    monkeypatch.setattr(env.routes, "_require_permission", lambda *a, **k: None)
    resp = env.routes.save_farm_rain_settings_action(
        farm.id,
        env.request(f"/fazendas/{farm.id}/pluviometria-config"),
        csrf_token="x",
        heavy_rain_mm=42.5,
        rainy_day_mm=2.0,
        alert_registered="1",
        alert_forecast=None,
        notify_dashboard="1",
        notify_bell="1",
        db=env.db,
        user=env.user,
    )
    assert resp.status_code == 303
    assert resp.headers["location"] == "/clima-agua"
    row = env.db.query(FarmRainSettings).filter_by(farm_id=farm.id).one()
    assert float(row.heavy_rain_mm) == 42.5
    assert float(row.rainy_day_mm) == 2.0
    assert row.alert_registered is True
    assert row.alert_forecast is False


def test_kml_file_parsing_and_collapsed_attachments_on_edit(env):
    from app.services.forms import extract_geojson_file

    kml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <kml xmlns="http://www.opengis.net/kml/2.2">
      <Document><Placemark><Polygon><outerBoundaryIs><LinearRing>
        <coordinates>-40.84,-14.86,0 -40.83,-14.86,0 -40.83,-14.85,0</coordinates>
      </LinearRing></outerBoundaryIs></Polygon></Placemark></Document>
    </kml>"""
    parsed = extract_geojson_file(kml)
    assert parsed is not None
    geom = json.loads(parsed)
    assert geom["type"] == "Polygon"
    assert len(geom["coordinates"][0]) == 4
    assert geom["coordinates"][0][0] == geom["coordinates"][0][-1]

    # Rejeita XML com DOCTYPE (proteção XXE)
    assert extract_geojson_file(b"<!DOCTYPE foo><kml><coordinates>0,0 1,0 1,1</coordinates></kml>") is None

    # Painel de perímetro da ficha aceita importar arquivo e pergunta qual área usar
    farm = env.db.query(Farm).one()
    farm.boundary_geojson = SAMPLE_GEOJSON
    env.db.commit()
    resp = env.routes.farm_detail_page(
        farm.id, env.request(f"/fazendas/{farm.id}?aba=territorio"), BackgroundTasks(), aba="territorio",
        db=env.db, user=env.user, csrf_token="x",
    )
    html = resp.body.decode("utf-8")
    assert "data-fz-perim-file" in html and ".kml" in html
    assert "Qual área usar na fazenda?" in html
    assert 'data-fz-ac="1"' in html and 'data-fz-ac="0"' in html
    assert "tolerância de 5%" not in html


def test_area_divergence_5_percent_rule_and_geometry_save_preserves_choice(env):
    from app.services.forms import calculate_geojson_area_hectares, evaluate_area_divergence

    poly_area = calculate_geojson_area_hectares(SAMPLE_GEOJSON)
    assert poly_area and poly_area > 0

    # Diferença <= 5%: mantém área declarada sem divergência
    within = evaluate_area_divergence(poly_area * 1.04, SAMPLE_GEOJSON)
    assert within["divergent"] is False

    # Exatamente 5%: ainda dentro da tolerância
    exact = evaluate_area_divergence(poly_area / 1.05, SAMPLE_GEOJSON)
    assert exact["divergent"] is False

    # Diferença > 5% (ex.: declarou 10 ha, polígono bem maior): sinaliza divergência com os dois valores
    divergent = evaluate_area_divergence(10.0, SAMPLE_GEOJSON)
    assert divergent["divergent"] is True
    assert divergent["declared_area"] == 10.0
    assert divergent["polygon_area"] == round(poly_area, 2)
    assert divergent["diff_pct"] > 5.0

    # Salvar geometria mantendo área declarada (padrão): preserva polígono e NÃO sobrescreve total_area
    farm = env.db.query(Farm).one()
    farm.total_area = 10.0
    env.db.commit()

    resp_keep = env.routes.update_farm_geometry_only(
        farm.id,
        env.request(f"/fazendas/{farm.id}/geometria"),
        csrf_token="x",
        boundary_geojson=SAMPLE_GEOJSON,
        redirect_to=f"/fazendas/{farm.id}",
        apply_polygon_area="0",
        db=env.db,
        user=env.user,
    )
    assert resp_keep.status_code == 303
    env.db.refresh(farm)
    assert float(farm.total_area) == 10.0
    assert farm.boundary_geojson is not None

    # Salvar geometria escolhendo usar área do mapa: atualiza total_area e preserva polígono
    resp_map = env.routes.update_farm_geometry_only(
        farm.id,
        env.request(f"/fazendas/{farm.id}/geometria"),
        csrf_token="x",
        boundary_geojson=SAMPLE_GEOJSON,
        redirect_to=f"/fazendas/{farm.id}",
        apply_polygon_area="1",
        db=env.db,
        user=env.user,
    )
    assert resp_map.status_code == 303
    env.db.refresh(farm)
    assert float(farm.total_area) == round(poly_area, 2)
    assert farm.boundary_geojson is not None


def test_farm_cascading_state_municipality_selector_and_api(env):
    from app.services.ibge_municipalities import (
        list_brazil_states,
        list_municipalities_by_uf,
        parse_location_uf_city,
    )

    states = list_brazil_states()
    assert len(states) == 27
    assert any(s["uf"] == "MG" and s["name"] == "Minas Gerais" for s in states)
    assert any(s["uf"] == "BA" and s["name"] == "Bahia" for s in states)

    mg_cities = list_municipalities_by_uf("mg")
    ba_cities = list_municipalities_by_uf("BA")
    assert len(mg_cities) >= 850 and "Patrocínio" in mg_cities
    assert len(ba_cities) >= 415 and "Vitória da Conquista" in ba_cities
    assert list_municipalities_by_uf("XX") == []

    assert parse_location_uf_city("Vitória da Conquista, BA") == ("BA", "Vitória da Conquista")
    assert parse_location_uf_city("vitoria da conquista - ba") == ("BA", "Vitória da Conquista")
    assert parse_location_uf_city("Patrocínio/MG") == ("MG", "Patrocínio")

    # Endpoint JSON /fazendas/municipios?uf=BA
    api_ok = env.routes.list_farm_municipalities_api(uf="BA", user=env.user)
    payload_ok = json.loads(api_ok.body.decode("utf-8"))
    assert payload_ok["ok"] is True
    assert payload_ok["uf"] == "BA"
    assert "Barra do Choça" in payload_ok["municipalities"]

    api_bad = env.routes.list_farm_municipalities_api(uf="ZZ", user=env.user)
    payload_bad = json.loads(api_bad.body.decode("utf-8"))
    assert payload_bad["ok"] is False and payload_bad["municipalities"] == []

    # Cadastro /fazendas/nova traz estado com busca de município
    new_html = env.routes.new_farm_page(
        env.request("/fazendas/nova"), db=env.db, user=env.user, csrf_token="x"
    ).body.decode("utf-8")
    assert "data-fz-uf" in new_html and "data-fz-city-input" in new_html
    assert "Minas Gerais" in new_html

    # Painel de identificação da ficha pré-seleciona UF e município existentes
    farm = env.db.query(Farm).one()
    farm.location = "Vitória da Conquista, BA"
    env.db.commit()
    detail_html = env.routes.farm_detail_page(
        farm.id, env.request(f"/fazendas/{farm.id}?painel=identificacao"), BackgroundTasks(),
        painel="identificacao", db=env.db, user=env.user, csrf_token="x",
    ).body.decode("utf-8")
    assert '<option value="BA" selected>' in detail_html
    assert 'value="Vitória da Conquista"' in detail_html
    assert 'data-open-panel="identificacao"' in detail_html

    # Geocodificação resolve instantaneamente pela base local IBGE para qualquer município selecionado
    geo_vc = json.loads(env.routes.geocode_farm_location(q="Vitória da Conquista, BA", user=env.user).body.decode("utf-8"))
    assert geo_vc["ok"] is True and geo_vc["source"] == "ibge_local"
    assert -15.5 < geo_vc["lat"] < -14.0 and -41.5 < geo_vc["lng"] < -40.0

    geo_pat = json.loads(env.routes.geocode_farm_location(q="Patrocínio, MG", user=env.user).body.decode("utf-8"))
    assert geo_pat["ok"] is True and geo_pat["source"] == "ibge_local"
    assert -19.5 < geo_pat["lat"] < -18.5 and -47.5 < geo_pat["lng"] < -46.5




def test_farm_car_uses_what_the_browser_fetched_from_sicar(env, monkeypatch):
    # Os servidores do CAR só respondem a acessos do Brasil; o navegador busca e o servidor confere.
    car = "BA-2925006-E817CC3F22DB437C871E523B4E664CAA"
    wfs = {"features": [{"geometry": json.loads(SAMPLE_GEOJSON_2), "properties": {"cod_imovel": car, "municipio": "Malhada", "uf": "BA", "area": 52.5, "status_imovel": "AT", "condicao": "Aguardando análise"}}]}
    calls = []
    def offline(numero):
        calls.append(numero)
        raise env.routes.CarPublicLookupError("O site do CAR não respondeu agora.")
    monkeypatch.setattr(env.routes, "lookup_public_car", offline)
    monkeypatch.setattr(env.routes, "_require_permission", lambda *a, **k: None)

    found = env.routes.lookup_farm_car_post(env.request("/fazendas/consultar-car"), csrf_token="x", car=car, car_dados=json.dumps(wfs), user=env.user)
    data = json.loads(found.body)["data"]
    assert found.status_code == 200 and not calls and data["status"] == "ATIVO" and data["location"] == "Malhada, BA"
    missing = env.routes.lookup_farm_car_post(env.request("/fazendas/consultar-car"), csrf_token="x", car=car, car_dados=json.dumps({"features": []}), user=env.user)
    assert missing.status_code == 422 and not calls

    farm = env.db.query(Farm).one()
    req = env.request(f"/fazendas/{farm.id}/car")
    applied = env.routes.update_farm_car_action(
        farm.id, req, BackgroundTasks(), csrf_token="x",
        car_registration_number=car, replace_perimeter="1", car_legal_reserve_ha=None, car_app_ha=None,
        car_dados=json.dumps(wfs), db=env.db, user=env.user,
    )
    assert applied.headers.get("location", "").endswith("aba=documentos")
    env.db.refresh(farm)
    assert not calls and farm.car_registration_number == car and farm.car_status == "ATIVO" and farm.car_declared_area == 52.5
    assert farm.boundary_geojson and "-40.85" in farm.boundary_geojson
