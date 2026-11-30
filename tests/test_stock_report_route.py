from datetime import date, timedelta

import pypdfium2

from app.services.stock_report_data import resolve_period
from tests.test_inputs_hub import hub  # noqa: F401
from tests.test_coffee_sales import env  # noqa: F401


def _text(pdf: bytes) -> str:
    doc = pypdfium2.PdfDocument(pdf)
    return "\n".join(doc[i].get_textpage().get_text_range() for i in range(len(doc)))


def _report(env, monkeypatch, *, finance: bool, **params):
    monkeypatch.setattr(env.routes, "user_has_permission", lambda db, user, code: finance)
    defaults = dict(modelo="lista", itens="todos", periodo="90", de=None, ate=None, prazo=90,
                    vencidos=None, valores=None, cegas=None)
    defaults.update(params)
    return env.routes.stock_report_pdf(env.request("/insumos/estoque/relatorio.pdf"), db=env.db, user=env.user, **defaults)


def test_relatorios_do_estoque_usam_dados_reais_e_respeitam_o_financeiro(hub, monkeypatch):
    env, x = hub
    lista = _report(env, monkeypatch, finance=False, valores="1")
    assert lista.media_type == "application/pdf"
    text = _text(lista.body)
    assert "Cloreto de potássio" in text and "Luva nitrílica" in text and "R$" not in text
    assert "R$" in _text(_report(env, monkeypatch, finance=True, valores="1").body)
    so_comb = _text(_report(env, monkeypatch, finance=False, itens="combustivel").body)
    assert "Diesel S10" in so_comb and "Cloreto de potássio" not in so_comb
    compras = _text(_report(env, monkeypatch, finance=False, modelo="compras").body)
    assert "Cloreto de potássio" in compras  # 8 sc com mínimo de 20
    validades = _text(_report(env, monkeypatch, finance=False, modelo="validades").body)
    assert "Fungicida azoxistrobina" in validades
    # completo sem acesso ao financeiro volta para a página
    negado = _report(env, monkeypatch, finance=False, modelo="completo")
    assert negado.status_code in (302, 303)
    completo = _report(env, monkeypatch, finance=True, modelo="completo")
    assert "Estoque de insumos" in _text(completo.body)


def test_pagina_do_estoque_traz_a_janela_de_relatorios_conforme_acesso(hub, monkeypatch):
    env, _ = hub
    monkeypatch.setattr(env.routes, "user_has_permission", lambda db, user, code: False)
    html = env.routes.stock_page(env.request("/insumos/estoque"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "data-rp-open" in html and 'value="contagem"' in html
    assert 'value="completo"' not in html and "Seu acesso não inclui o Financeiro" in html
    monkeypatch.setattr(env.routes, "user_has_permission", lambda db, user, code: True)
    html = env.routes.stock_page(env.request("/insumos/estoque"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert 'value="completo"' in html and "Incluir valores em R$" in html


def test_periodos_do_relatorio():
    today = date(2026, 11, 29)
    assert resolve_period("mes", today) == (date(2026, 11, 1), today)
    assert resolve_period("passado", today) == (date(2026, 10, 1), date(2026, 10, 31))
    assert resolve_period("90", today) == (today - timedelta(days=89), today)
    assert resolve_period("datas", today, None, "2026-10-05", "2026-10-20") == (date(2026, 10, 5), date(2026, 10, 20))
    assert resolve_period("datas", today, None, "2026-12-20", "2027-01-05")[1] == today
