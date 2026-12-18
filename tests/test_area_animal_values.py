"""Configurações › Valor dos animais: valor por animal por categoria (e raça) que preenche a relação de semoventes."""

import json

from app.services import area_animal_values as av
from app.services import area_herd_tables as ht
from test_area_analysis import area_app  # noqa: F401
from test_area_herd_tables import prod  # noqa: F401
from test_area_production import _db_scope


def save(prod, dados):
    return prod.app.post("/sisgeo/configuracoes/valor-animais/salvar", data={"csrf_token": prod.csrf, "dados": json.dumps(dados)})


def test_page_saves_values_by_category_and_breed(prod):  # noqa: F811
    page = prod.app.get("/sisgeo/configuracoes/valor-animais")
    assert page.status_code == 200 and "Valor dos animais" in page.text
    ok = save(prod, {"Bovino": {"Matrizes": {"v": "4.200,00", "racas": [{"r": "Nelore", "v": "4.500,00"}, {"r": "", "v": ""}]},
                                "Novilhos": {"v": "3.100,00", "racas": []}, "Touros": {"v": "", "racas": []}, "Inventada": {"v": "9,00"}},
                     "Dragão": {"X": {"v": "1,00"}}})
    assert ok.status_code == 200, ok.text
    db, scope = _db_scope(prod)
    assert av.table(db, scope) == {"Bovino": {"Matrizes": {"v": 4200.0, "racas": {"Nelore": 4500.0}}, "Novilhos": {"v": 3100.0, "racas": {}}}}
    bov = next(e for e in ok.json()["data"]["especies"] if e["k"] == "Bovino")
    assert bov["n"] == 2 and next(c for c in bov["categorias"] if c["t"] == "Touros")["v"] == 0.0
    # as tabelas de pastos e rebanho continuam no mesmo lugar e uma não apaga a outra
    ht.save(db, scope, {"apasc": {"cc": {"ua": 1.9, "uaha": {"ext": 1.2, "semi": 2.5, "int": 3.0}}}})
    assert av.table(db, scope)["Bovino"]["Novilhos"]["v"] == 3100.0


def test_invalid_values_are_refused(prod):  # noqa: F811
    r = save(prod, {"Bovino": {"Matrizes": {"v": "1,00", "racas": [{"r": "", "v": "10,00"}]}}})
    assert r.status_code == 422 and "raça" in r.json()["message"]
    r = save(prod, {"Bovino": {"Matrizes": {"v": "1,00", "racas": [{"r": "Nelore", "v": "1,00"}, {"r": "nelore", "v": "2,00"}]}}})
    assert r.status_code == 422 and "duas vezes" in r.json()["message"]


def test_livestock_form_receives_the_values(area_app):  # noqa: F811
    from test_area_livestock import Sheet

    sheet = Sheet(area_app)
    r = sheet.app.post("/sisgeo/configuracoes/valor-animais/salvar",
                       data={"csrf_token": sheet.csrf, "dados": json.dumps({"Ovino": {"Ovelhas": {"v": "650,00", "racas": [{"r": "Dorper", "v": "900,00"}]}}})})
    assert r.status_code == 200, r.text
    page = sheet.app.get(sheet.url)
    raw = page.text.split('id="smv-opcoes">', 1)[1].split("</script>", 1)[0]
    assert json.loads(raw)["valores"] == {"Ovino": {"Ovelhas": {"v": 650.0, "racas": {"Dorper": 900.0}}}}
