"""Aba Laudos das Configurações do SiSGeo: quem assina, numeração, rodapé e o modelo de cada laudo."""

import json
from datetime import date

from app.db.session import get_db
from app.models.area_record import AreaValuationReport
from app.services import area_company
from app.services import area_report_settings as ars
from app.services.area_records import Scope
from test_area_analysis import ADMIN, area_app  # noqa: F401
from test_area_cessions import Office
from test_area_livestock import _pdf_text
from test_area_valuation import _save


def _db(o):
    return next(o.app.app.dependency_overrides[get_db]())


def _geral(o, dados):
    return o.app.post("/sisgeo/configuracoes/laudos/geral", data={"csrf_token": o.csrf, "dados": json.dumps(dados)})


def _modelo(o, kind, dados):
    return o.app.post(f"/sisgeo/configuracoes/laudos/modelo/{kind}", data={"csrf_token": o.csrf, "dados": json.dumps(dados)})


def test_fill_swaps_fields_and_drops_unknown_ones():
    assert ars.fill("O imóvel {imóvel} em {município}.", {"imóvel": "Fazenda A", "município": "Carinhanha"}) == "O imóvel Fazenda A em Carinhanha."
    assert ars.fill("Valor {valor total} {outro}.", {"valor total": "R$ 10"}) == "Valor R$ 10 ."


def test_numbers_follow_the_old_valuation_numbers_and_keep_the_same_reference(area_app):  # noqa: F811
    o = Office(area_app)
    db, scope, year = _db(o), Scope(1, ADMIN), date.today().year
    db.add(AreaValuationReport(organization_id=1, number=f"{year}/007", value=1, purpose="x", file_name="a.pdf", pdf=b"%PDF"))
    db.flush()
    assert ars.preview_number(db, scope) == f"LA-{year}/0008"
    first = ars.take_number(db, scope, "producao", "12")
    assert first == f"LA-{year}/0008" and ars.take_number(db, scope, "producao", "12") == first  # gerado de novo, mesmo número
    assert ars.take_number(db, scope, "avaliacao") == f"LA-{year}/0009" and ars.take_number(db, scope, "avaliacao") == f"LA-{year}/0010"


def test_page_saves_signer_numbering_footer_and_model(area_app):  # noqa: F811
    o = Office(area_app)
    db, scope = _db(o), Scope(1, ADMIN)
    a = area_company.save_technician(db, scope, {"name": "Ana Técnica", "registry": "CREA-BA 1234"}, ADMIN)
    b = area_company.save_technician(db, scope, {"name": "Beto Técnico", "registry": "CREA-BA 5678"}, ADMIN)
    db.commit()
    page = o.app.get("/sisgeo/configuracoes/laudos")
    assert page.status_code == 200 and "Laudos" in page.text and 'data-view="laudos"' in page.text
    year = date.today().year

    r = _geral(o, {"assina": b.id, "prefixo": "lt", "proximo": "25", "rodape": False})
    assert r.status_code == 200, r.text
    g = r.json()["data"]["geral"]
    assert g["assina"] == b.id and g["prefixo"] == "LT" and g["proximo_t"] == f"LT-{year}/0025" and g["rodape"] is False
    db.expire_all()
    assert area_company.for_documents(db, scope)["technicians"][0]["name"] == "Beto Técnico"
    assert _geral(o, {"proximo": "x"}).status_code == 422
    assert a.id

    # modelo: parte opcional desligada e texto próprio; parte com cadeado não desliga
    r = _modelo(o, "avaliacao", {"partes": {"pesquisa": False, "capa": False}, "texto": "Laudo de {imóvel} assinado por {técnico}."})
    assert r.status_code == 200, r.text
    av = next(m for m in r.json()["data"]["modelos"] if m["key"] == "avaliacao")
    on = {p["k"]: p["on"] for p in av["partes"]}
    assert av["editado"] and on["pesquisa"] is False and on["capa"] is True and av["texto"].startswith("Laudo de {imóvel}")
    assert _modelo(o, "uso", {"partes": {}}).status_code == 422  # laudo de uso do solo não tem modelo para editar

    # o laudo de avaliação sai com o número novo, sem a pesquisa de mercado e com o texto do modelo
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    _save(o, prop, "amostras", [{"nome": "Fazenda A", "area": "100,00", "preco": "900.000,00"}, {"nome": "Sítio B", "area": "50", "preco": "500000"}])
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])
    out = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Garantia de crédito rural", "tecnico": "0"}).json()
    assert out["ok"] and out["data"]["number"] == f"LT-{year}/0025"
    _, text = _pdf_text(o.app.get(out["data"]["url"]).content)
    assert f"Laudo nº LT-{year}/0025" in text and "Pesquisa de mercado" not in text
    assert "Laudo de Fazenda Lagoa Serena assinado por Beto Técnico." in text

    # voltar ao texto do SiSGeo e religar a parte
    r = _modelo(o, "avaliacao", {"partes": {"pesquisa": True}, "padrao_texto": True})
    av = next(m for m in r.json()["data"]["modelos"] if m["key"] == "avaliacao")
    assert not av["editado"] and av["texto"] == av["texto_padrao"]


def test_footer_carries_the_company_contact(area_app):  # noqa: F811
    o = Office(area_app)
    db, scope = _db(o), Scope(1, ADMIN)
    area_company.save(db, scope, {"legal_name": "Assistência Técnica Exemplo", "phone": "(77) 3000-0000", "email": "contato@exemplo.com",
                                  "street": "Rua das Flores", "number": "120", "city": "Guanambi", "state": "BA"}, ADMIN)
    db.commit()
    assert "(77) 3000-0000" in ars.footer_line(db, scope) and "contato@exemplo.com" in ars.footer_line(db, scope)
    prop = o.prop(o.client("Paulo Exemplo", "111.444.777-35"))
    _save(o, prop, "amostras", [{"nome": "Fazenda A", "area": "100,00", "preco": "900.000,00"}, {"nome": "Sítio B", "area": "50", "preco": "500000"}])
    _save(o, prop, "classes", [{"key": "pastagem", "name": "Pastagem", "area": 100, "classe": "III", "acesso": "Ótima"}])
    out = o.app.post(f"/sisgeo/imoveis/{prop}/avaliacao/emitir", data={"csrf_token": o.csrf, "finalidade": "Arrendamento"}).json()
    _, text = _pdf_text(o.app.get(out["data"]["url"]).content)
    assert "(77) 3000-0000" in text
    assert _geral(o, {"rodape": False}).status_code == 200
    assert ars.footer_line(db, scope) == ""
