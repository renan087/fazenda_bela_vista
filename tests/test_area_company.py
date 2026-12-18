"""Empresa de assistência técnica do SiSGeo: cadastro, logotipo, técnicos e uso nos documentos."""

import io
import json

import pytest
from PIL import Image

from app.db.session import get_db
from app.models import AreaCompany, AreaTechnician
from app.services import area_company, area_report, coffee_buyers
from app.services.area_records import Scope
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401
from test_area_livestock import BASE, _pdf_text

CNPJ, CPF = "11.222.333/0001-81", "529.982.247-25"
COMPANY = {"document": CNPJ, "legal_name": "Terra Rica Assistência Técnica Rural Ltda", "name": "Terra Rica", "registry": "CREA-BA 12345", "phone": "77999000000", "email": "contato@exemplo.com",
           "street": "Avenida Olívia Flores", "number": "1200", "district": "Candeias", "city": "Vitória da Conquista", "state": "BA", "postal_code": "45028-610",
           "manager_name": "Ana Moreira", "manager_document": CPF}
EDIT = {"x": 0, "y": 0, "z": 1, "g": 0, "q": 0, "fl": 1, "cx": 90, "cy": 100, "cw": 300, "ch": 100, "fu": True, "fo": "livre"}


def _image(size=(300, 100), fmt="PNG", color="white"):
    out = io.BytesIO()
    Image.new("RGB", size, color).save(out, fmt)
    return out.getvalue()


class Office:
    def __init__(self, app, email=ADMIN):
        self.app, self.csrf = app, app.post("/test-session", params={"email": email}).json()["csrf_token"]

    def post(self, path, files=None, **data):
        return self.app.post("/sisgeo/empresa" + path, data={"csrf_token": self.csrf, **data}, files=files)

    def tech(self, name, **data):
        return self.post("/tecnicos/salvar", name=name, **data)


@pytest.fixture
def office(area_app):  # noqa: F811
    return Office(area_app)


def test_page_and_account_menu(office):
    html = office.app.get("/sisgeo/empresa").text
    assert 'id="ep-data"' in html and html.count('href="/sisgeo/empresa"') == 2
    assert "Preencha uma vez" not in html


def test_save_company_and_validations(office):
    assert "razão social" in office.post("/salvar", legal_name="").json()["message"]
    assert "não existe" in office.post("/salvar", **{**COMPANY, "document": "11.222.333/0001-82"}).json()["message"]
    assert "CPF do responsável" in office.post("/salvar", **{**COMPANY, "manager_document": "111.111.111-11"}).json()["message"]
    assert "DDD" in office.post("/salvar", **{**COMPANY, "phone": "99900"}).json()["message"]
    assert "número do registro" in office.post("/salvar", **{**COMPANY, "registry": "CREA-BA"}).json()["message"]
    data = office.post("/salvar", **COMPANY).json()["data"]
    assert (data["company"]["document"], data["company"]["phone"], data["state"]) == (CNPJ, "(77) 99900-0000", "BA")
    assert "Avenida Olívia Flores, 1200" in data["company"]["address_label"]
    # salvar de novo muda o mesmo cadastro; sem nome nos documentos, vale a razão social
    data = office.post("/salvar", legal_name="Outra Razão Ltda").json()["data"]["company"]
    assert (data["name"], data["document"], data["city"]) == ("Outra Razão Ltda", "", "Vitória da Conquista")


def test_each_user_sees_only_the_own_company(office):
    office.post("/salvar", **COMPANY)
    assert area_company.MODELS == (AreaCompany, AreaTechnician)
    db = next(office.app.app.dependency_overrides[get_db]())
    assert area_company.overview(db, Scope(1, ADMIN))["company"]["name"] == "Terra Rica"
    assert area_company.overview(db, Scope(1, OTHER))["company"] is None


def test_logo_is_kept_with_the_original_to_adjust_again(office):
    assert office.app.get("/sisgeo/empresa/logotipo").status_code == 404
    bad = office.post("/salvar", files={"logo": ("x.png", b"<svg/>", "image/png")}, **COMPANY)
    assert bad.status_code == 422 and "PNG ou JPG" in bad.json()["message"]
    files = {"logo": ("l.png", _image((2000, 400)), "image/png"), "logo_source": ("o.jpg", _image((800, 600), "JPEG"), "image/jpeg")}
    company = office.post("/salvar", files=files, logo_edit=json.dumps(EDIT), **COMPANY).json()["data"]["company"]
    assert company["logo"].endswith("?v=1") and company["logo_edit"]["cw"] == 300
    assert Image.open(io.BytesIO(office.app.get(company["logo"]).content)).size == (1000, 200)
    assert Image.open(io.BytesIO(office.app.get("/sisgeo/empresa/logotipo/original").content)).size == (800, 600)
    assert office.post("/salvar", **COMPANY).json()["data"]["company"]["logo"] == company["logo"]  # salvar sem mexer no logotipo não apaga
    assert office.post("/salvar", logo_remove="1", **COMPANY).json()["data"]["company"]["logo"] == ""
    assert area_company._edit('{"x": NaN}') == {} and area_company._edit(json.dumps({**EDIT, "x": float("nan")})) == {}


def test_technicians_have_always_one_default(office):
    assert "nome do técnico" in office.tech("").json()["message"]
    assert "CPF do técnico" in office.tech("Ana", registry="CFTA 111.111.111-11").json()["message"]
    first = office.tech("Carlos Pereira", role="Engenheiro agrônomo", registry="CREA-BA 12345/D").json()["data"]["technicians"]
    assert first[0]["is_default"]
    people = office.tech("Ana Moreira", registry=f"CFTA {CPF}", document=CPF).json()["data"]["technicians"]
    assert [t["is_default"] for t in people] == [True, False]
    people = office.post(f"/tecnicos/{people[1]['id']}/padrao").json()["data"]["technicians"]
    assert [t["is_default"] for t in people] == [False, True]
    people = office.post(f"/tecnicos/{people[1]['id']}/excluir").json()["data"]["technicians"]
    assert [(t["name"], t["is_default"]) for t in people] == [("Carlos Pereira", True)]
    assert office.post("/tecnicos/999/excluir").status_code == 422


def test_cnpj_lookup_fills_without_saving(office, monkeypatch):
    payload = {"razao_social": "TERRA RICA ASSISTENCIA LTDA", "nome_fantasia": "", "cep": "45028610", "descricao_tipo_de_logradouro": "AVENIDA", "logradouro": "OLIVIA FLORES", "numero": "1200",
               "municipio": "VITORIA DA CONQUISTA", "uf": "BA", "ddd_telefone_1": "7734210000", "descricao_situacao_cadastral": "BAIXADA",
               "qsa": [{"nome_socio": "JOSE SILVA", "qualificacao_socio": "Sócio"}, {"nome_socio": "ANA MOREIRA", "qualificacao_socio": "Sócio-Administrador"}]}
    monkeypatch.setattr(coffee_buyers, "_get_json", lambda url: payload)
    data = office.post("/cnpj", cnpj=CNPJ).json()["data"]
    assert (data["legal_name"], data["name"], data["phone"], data["manager_name"], data["active"]) == ("Terra Rica Assistencia Ltda", "Terra Rica Assistencia Ltda", "(77) 3421-0000", "Ana Moreira", False)
    assert data["address"]["postal_code"] == "45028-610"
    assert "14 números" in office.post("/cnpj", cnpj="123").json()["message"]
    monkeypatch.setattr(coffee_buyers, "_get_json", lambda url: None)
    assert "à mão" in office.post("/cnpj", cnpj=CNPJ).json()["message"]
    assert json.loads(office.app.get("/sisgeo/empresa").text.split('id="ep-data">')[1].split("</script>")[0])["company"] is None


def test_documents_come_filled(office):
    office.post("/salvar", **COMPANY)
    office.tech("Carlos Pereira", role="Engenheiro agrônomo", registry="CREA-BA 12345/D", document=CPF)
    office.tech("Ana Moreira", role="Técnica em agropecuária", registry=f"CFTA {CPF}", is_default="1")
    page = office.app.get("/sisgeo?nova=1").text
    filled = json.loads(page.split('id="aa-office">')[1].split("</script>")[0])
    assert [t["name"] for t in filled["technicians"]] == ["Ana Moreira", "Carlos Pereira"] and "document" not in filled["technicians"][1]
    client = office.app.post("/sisgeo/clientes/salvar", data={"csrf_token": office.csrf, "name": "João da Silva", "document": "123.456.789-09"}).json()["id"]
    url = f"/sisgeo/clientes/{client}/semoventes"
    signer = office.app.post(url + "/salvar", data={"csrf_token": office.csrf, "dados": json.dumps(BASE)}).json()["data"]["signer"]
    assert (signer["company"], signer["name"], signer["registry"]) == ("Terra Rica", "Ana Moreira", f"CFTA {CPF}")
    sent = {**{k: signer[k] for k in ("company", "name", "role", "registry")}, "checked": True}
    out = office.app.post(url + "/emitir", data={"csrf_token": office.csrf, "dados": json.dumps(sent)}).json()
    text = _pdf_text(office.app.get(f"{url}/emitidas/{out['id']}/pdf").content)[1]
    assert f"CFTA {CPF}" in text and "CREA CFTA" not in text


def test_registry_and_cover_logo():
    assert [area_company.registry_label(v) for v in ("BA 1/D", "CREA-BA 1/D", "CFTA 1", "")] == ["CREA BA 1/D", "CREA-BA 1/D", "CFTA 1", ""]
    dark = Image.new("RGBA", (40, 20), (0, 0, 0, 0))
    dark.paste((20, 60, 30, 255), (5, 5, 30, 15))
    light = Image.new("RGBA", (40, 20), (0, 0, 0, 0))
    light.paste((250, 250, 250, 255), (5, 5, 30, 15))
    assert area_report._dark_cutout(dark) and not area_report._dark_cutout(light) and not area_report._dark_cutout(Image.new("RGBA", (4, 4), (0, 0, 0, 255)))


def test_livestock_pdf_has_company_logo_and_data(office):
    office.post("/salvar", files={"logo": ("l.png", _image((600, 200), color="green"), "image/png")}, logo_edit=json.dumps(EDIT), **COMPANY)
    client = office.app.post("/sisgeo/clientes/salvar", data={"csrf_token": office.csrf, "name": "João da Silva", "document": "123.456.789-09"}).json()["id"]
    url = f"/sisgeo/clientes/{client}/semoventes"
    office.app.post(url + "/salvar", data={"csrf_token": office.csrf, "dados": json.dumps(BASE)})
    sent = {"checked": True, "company": "Terra Rica", "name": "Ana Moreira", "role": "Engenheira agrônoma", "registry": "BA 1/D"}
    out = office.app.post(url + "/emitir", data={"csrf_token": office.csrf, "dados": json.dumps(sent)}).json()
    pdf = office.app.get(f"{url}/emitidas/{out['id']}/pdf").content
    text = _pdf_text(pdf)[1]
    assert b"/Subtype /Image" in pdf  # logotipo da empresa no cabeçalho
    for piece in ("Terra Rica", f"CNPJ {CNPJ}", "Vitória da Conquista - BA", "Declaração de semoventes"):
        assert piece in text, piece
