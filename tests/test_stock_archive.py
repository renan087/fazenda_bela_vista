"""Estoque: arquivar item que a fazenda não usa mais (sai da lista e dos relatórios, histórico fica)."""
from datetime import date, datetime, timedelta

import pytest

from app.models.input_catalog import InputCatalog
from app.services import inputs_hub as ih
from app.services.stock_report_data import load_stock_report_data
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_inputs_hub import _entry, _item, hub  # noqa: F401


@pytest.fixture
def zerados(hub):
    env, x = hub
    farm_id = env.scope["active_farm_id"]
    org_id = x["kcl"].organization_id
    velho = _item(env.db, "Roundup Original", category="Herbicida", unit="L", organization_id=org_id)
    e = _entry(env.db, velho, farm_id, 20, "L", 30, bought=date.today() - timedelta(days=400))
    e.available_quantity = 0
    recente = _item(env.db, "Ureia 46%", unit="sc", organization_id=org_id)
    e2 = _entry(env.db, recente, farm_id, 10, "sc", 150, bought=date.today() - timedelta(days=10))
    e2.available_quantity = 0
    env.db.commit()
    return env, {**x, "velho": velho, "recente": recente}


def _names(items):
    return {i["name"] for i in items}


def test_stale_items_only_suggests_zeroed_and_idle_for_six_months(zerados):
    env, x = zerados
    items = ih.build_stock_items(env.routes._repository(env.db), env.scope["active_farm_id"], date.today())
    assert _names(ih.stale_items(items)) == {"Roundup Original"}


def test_archive_hides_item_from_list_and_reports_but_keeps_history(zerados):
    env, x = zerados
    farm_id = env.scope["active_farm_id"]
    resp = env.routes.archive_stock_items_action(env.request("/insumos/estoque/arquivar"), csrf_token="x",
                                                 item_id=[str(x["velho"].id)], next_url=None, db=env.db, user=env.user)
    assert resp.status_code == 303 and resp.headers["location"] == "/insumos/estoque"
    assert env.db.get(InputCatalog, x["velho"].id).is_active is False
    assert x["velho"].purchase_entries, "o histórico de compras continua guardado"
    repo = env.routes._repository(env.db)
    assert "Roundup Original" not in _names(ih.build_stock_items(repo, farm_id, date.today()))
    assert "Roundup Original" in _names(ih.build_stock_items(repo, farm_id, date.today(), include_archived=True))
    today = date.today()
    report = load_stock_report_data(repo, farm_id=farm_id, today=today, now=datetime.now(), start=today - timedelta(days=90),
                                    end=today, issued_by="Teste")
    assert "Roundup Original" not in {i.name for i in report.items}

    html = env.routes.stock_page(env.request("/insumos/estoque"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert f'data-es-row="{x["velho"].id}"' not in html
    assert "Mostrar arquivados (1)" in html and "Arquivados · 1" in html
    assert "Roundup Original arquivado." in html and 'action="/insumos/estoque/reativar"' in html


def test_cannot_archive_item_with_stock(zerados):
    env, x = zerados
    env.routes.archive_stock_items_action(env.request("/insumos/estoque/arquivar"), csrf_token="x",
                                          item_id=[str(x["kcl"].id), str(x["velho"].id)], next_url=None, db=env.db, user=env.user)
    assert "ainda tem saldo" in env.session.pop("flash")["message"]
    assert env.db.get(InputCatalog, x["kcl"].id).is_active is True
    assert env.db.get(InputCatalog, x["velho"].id).is_active is True


def test_bulk_archive_and_reactivate(zerados):
    env, x = zerados
    ids = [str(x["velho"].id), str(x["recente"].id)]
    env.routes.archive_stock_items_action(env.request("/insumos/estoque/arquivar"), csrf_token="x",
                                          item_id=ids, next_url=None, db=env.db, user=env.user)
    assert env.session["stock_archived_undo"]["message"] == "2 itens arquivados. A lista ficou mais limpa."
    env.routes.reactivate_stock_items_action(env.request("/insumos/estoque/reativar"), csrf_token="x",
                                             item_id=ids, next_url="https://evil.com", db=env.db, user=env.user)
    assert env.db.get(InputCatalog, x["velho"].id).is_active is True
    assert env.db.get(InputCatalog, x["recente"].id).is_active is True
    assert "stock_archived_undo" not in env.session
    assert env.session.pop("flash")["message"] == "2 itens voltaram para a lista do estoque."


def test_stock_page_shows_item_menu_and_stale_review(zerados):
    env, x = zerados
    html = env.routes.stock_page(env.request(f"/insumos/estoque?item={x['velho'].id}"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert 'aria-label="Mais opções"' in html
    assert f'data-es-archive="{x["velho"].id}"' in html
    assert f'data-es-archive="{x["kcl"].id}"' not in html and "Dê baixa antes de arquivar" in html
    assert "1 item está zerado há mais de 6 meses." in html
    assert f'name="item_id" value="{x["velho"].id}" data-es-stale-item checked' in html
    assert f'value="{x["recente"].id}" data-es-stale-item' not in html


def test_buying_an_archived_item_again_brings_it_back(zerados):
    env, x = zerados
    x["velho"].is_active = False
    env.db.commit()
    from app.services.forms import _resolve_input_catalog
    item = _resolve_input_catalog(env.routes._repository(env.db), "Roundup Original", "L", organization_id=x["velho"].organization_id)
    assert item.id == x["velho"].id and item.is_active is True
