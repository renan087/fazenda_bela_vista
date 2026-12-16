"""Relação de semoventes do SiSGeo: animais por imóvel, marca, declaração do rebanho e PDF para o banco."""

import io
import json

import pypdfium2
import pytest
from PIL import Image

from app.db.session import get_db
from app.models import AreaLivestockDeclaration, AreaLivestockDocument, AreaLivestockGroup, AreaLivestockSheet
from app.services import area_livestock
from test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401

BASE = {"place": "Fazenda Água Limpa", "species": "Bovino", "category": "Matrizes", "quantity": "80", "breed": "nelore", "blood": "1/2 sangue", "color": "branca",
        "purpose": "Cria", "age_months": "48", "unit_value": "4.500,00", "all_mine": True, "pledgeable": True, "lien": "nao"}
GARROTES = {**BASE, "category": "Garrotes", "quantity": "30", "unit_value": "3.400,00", "lien": "externo", "lien_holder": "Banco Exemplo", "lien_contract": "0000/2025"}
TOUROS = {**BASE, "place": "sítio são josé", "category": "Touros", "quantity": "2", "unit_value": "12.000,00", "all_mine": False, "share": "50", "partner_name": "Maria Andrade"}


class Sheet:
    """Atalhos para as rotas da relação de um cliente."""

    def __init__(self, app):
        self.app = app
        self.csrf = app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
        self.client = app.post("/sisgeo/clientes/salvar", data={"csrf_token": self.csrf, "name": "João da Silva", "document": "123.456.789-09"}).json()["id"]
        app.post("/sisgeo/imoveis/salvar", data={"csrf_token": self.csrf, "dados": "{}", "name": "Fazenda Água Limpa", "client_id": self.client, "location": "Piatã, BA", "registration": "1.234"})
        self.url = f"/sisgeo/clientes/{self.client}/semoventes"

    def post(self, path, data=None, files=None, client=None):
        url = f"/sisgeo/clientes/{client}/semoventes" if client else self.url
        return self.app.post(url + path, data={"csrf_token": self.csrf, **({"dados": json.dumps(data)} if data is not None else {})}, files=files)

    def add(self, *groups):
        for group in groups:
            reply = self.post("/salvar", group)
            assert reply.status_code == 200, reply.text
        return reply.json()

    def db(self):
        return next(self.app.app.dependency_overrides[get_db]())

    def emit(self, **extra):
        return self.post("/emitir", {"checked": True, "company": "Exemplo Rural", "name": "Carlos Pereira", "role": "Engenheiro agrônomo", "registry": "BA 00000/D", **extra})


@pytest.fixture
def sheet(area_app):  # noqa: F811
    return Sheet(area_app)


def _pdf_text(content):
    pages = pypdfium2.PdfDocument(content)
    return len(pages), "\n".join(page.get_textpage().get_text_range() for page in pages)


def test_page_lists_animals_by_property_and_sums_what_is_free(sheet):
    empty = sheet.app.get(sheet.url)
    assert empty.status_code == 200 and "Semoventes" in empty.text
    out = sheet.add(BASE, GARROTES, TOUROS)
    assert "id" in out
    data = out["data"]
    assert [(p["name"], p["animals"], p["total"]) for p in data["places"]] == [("Fazenda Água Limpa", 110, 462000.0), ("Sítio São José", 2, 24000.0)]
    assert data["places"][0]["detail"] == "Piatã, BA · Matrícula 1.234" and data["places"][1]["detail"] == ""  # o segundo não está no cadastro
    first = data["places"][0]["groups"][0]
    assert (first["breed"], first["color"], first["missing"]) == ("Nelore", "Branca", [])
    t = data["totals"]
    # livre: matrizes inteiras + metade dos touros; dívida: garrotes; fora: a outra metade dos touros
    assert (t["animals"], t["total"], t["free"], t["owed"], t["outside"]) == (112, 486000.0, 372000.0, 102000.0, 12000.0)
    assert (t["females"], t["males"], t["other_sex"], t["has_blocked"]) == (80, 32, 0, False)
    records = sheet.app.get("/sisgeo/imoveis").text
    assert '"livestock": {"animals": 112, "places": 2}' in records


def test_group_can_be_corrected_and_deleted(sheet):
    group = sheet.add(BASE)["id"]
    changed = sheet.post("/salvar", {**BASE, "id": group, "quantity": "50", "pledgeable": False}).json()["data"]
    assert changed["totals"]["animals"] == 50 and changed["totals"]["free"] == 0 and changed["totals"]["has_blocked"] is True
    assert sheet.post("/grupos/999/excluir").status_code == 422
    assert sheet.post(f"/grupos/{group}/excluir").json()["data"]["places"] == []


@pytest.mark.parametrize("change,message", [
    ({"place": ""}, "imóvel"), ({"species": ""}, "espécie"), ({"category": " "}, "categoria"), ({"quantity": "0"}, "quantidade"), ({"quantity": "1.5"}, "quantidade"),
    ({"unit_value": ""}, "valor"), ({"unit_value": "NaN"}, "valor"), ({"unit_value": "-5"}, "valor"), ({"all_mine": False, "share": "100"}, "1 a 99"),
    ({"all_mine": False, "share": "50", "partner_document": "123"}, "CPF"), ({"age_months": "900"}, "idade"), ({"lien": "talvez"}, "dívida"), ({"id": "77"}, "Não achei"),
])
def test_group_errors_say_what_to_fix(sheet, change, message):
    reply = sheet.post("/salvar", {**BASE, **change})
    assert reply.status_code == 422 and message in reply.json()["message"]


def test_brand_is_stored_as_png_and_bad_files_are_refused(sheet):
    photo = io.BytesIO()
    Image.new("RGB", (1600, 900), "gray").save(photo, "JPEG")
    data = {"place": "perna", "side": "direita", "ear_mark": "corte na ponta", "registry": "12"}
    assert sheet.app.get(sheet.url + "/marca").status_code == 404
    assert sheet.post("/marca", {**data, "side": ""}).status_code == 422
    assert "JPG ou PNG" in sheet.post("/marca", data, {"imagem": ("x.png", b"<svg/>", "image/png")}).json()["message"]
    brand = sheet.post("/marca", data, {"imagem": ("marca.jpg", photo.getvalue(), "image/jpeg")}).json()["data"]["brand"]
    assert (brand["label"], brand["version"]) == ("perna direita", 1)
    served = sheet.app.get(sheet.url + "/marca")
    assert served.headers["content-type"] == "image/png" and max(Image.open(io.BytesIO(served.content)).size) == 640
    assert sheet.post("/marca", {**data, "place": "cara"}).json()["data"]["brand"]["label"] == "cara, lado direito"
    assert sheet.app.get(sheet.url + "/marca").status_code == 200  # trocar o lugar não apaga o desenho


def test_declaration_is_kept_per_property(sheet):
    sheet.add(BASE, TOUROS)
    entries = [{"place": "Fazenda Água Limpa", "animals": "84", "date": "20/09/2026"}, {"place": "Sítio São José", "animals": "", "date": ""}]
    data = sheet.post("/declaracoes", entries, {"pdf_0": ("Declaração ADAB.pdf", b"%PDF-1.4 x", "application/pdf")}).json()["data"]
    first = data["places"][0]["declaration"]
    assert (first["animals"], first["date"], first["file_name"]) == (84, "20/09/2026", "declaracao-adab.pdf") and data["places"][1]["declaration"] is None
    assert data["agency"] == "ADAB"
    pdf = f"{sheet.url}/declaracoes/{first['id']}/pdf"
    assert sheet.app.get(pdf).content == b"%PDF-1.4 x"
    assert sheet.post("/declaracoes", [{**entries[0], "date": "31/02/2026"}]).status_code == 422
    assert sheet.post("/declaracoes", entries[:1], {"pdf_0": ("a.pdf", b"nada", "application/pdf")}).status_code == 422
    sheet.post("/declaracoes", [{**entries[0], "remove_file": True}])
    assert sheet.app.get(pdf).status_code == 404


def test_pdf_has_only_the_model_fields_and_is_kept(sheet):
    assert "Adicione os animais" in sheet.emit().json()["message"]
    sheet.add(BASE, GARROTES, TOUROS)
    assert "conferiu" in sheet.emit(checked=False).json()["message"]
    out = sheet.emit().json()
    assert out["data"]["documents"][0]["animals"] == 112 and out["data"]["signer"]["company"] == "Exemplo Rural"
    served = sheet.app.get(f"{sheet.url}/emitidas/{out['id']}/pdf")
    assert served.headers["content-type"] == "application/pdf" and "relacao-de-semoventes-joao-da-silva.pdf" in served.headers["content-disposition"]
    pages, text = _pdf_text(served.content)
    assert pages == 1
    for piece in ("Declaração de semoventes", "João da Silva", "123.456.789-09", "Fazenda Água Limpa", "Sítio São José", "360.000,00", "Externo", "Subtotal", "R$ 486.000,00",
                  "112 animais", "Penhorável:", "Declaro para os devidos fins", "CREA BA 00000/D", "Assinatura do cadastrado",
                  "Garantia de dívida com terceiros", "Credor: Banco Exemplo", "Contrato: 0000/2025", "Validamos as informações"):
        assert piece in text, piece
    assert text.count("Garantia de dívida") == 1  # só embaixo do animal que está preso
    for extra in ("SiSFarm", "SiSGeo", "Maria Andrade", "ADAB", "Todos os animais apresentam marca", "Folha"):
        assert extra not in text, extra
    place = next(line for line in text.splitlines() if "Fazenda Água Limpa" in line)
    assert place.index("Fazenda") < place.index("Matrícula 1.234") < place.index("Piatã, BA")  # tudo na mesma linha


def test_pdf_place_line_never_breaks_or_overflows():
    from app.services import area_livestock_pdf as paper

    paper._register_fonts()
    detail = "  ·  Matrícula 12.345  ·  Vitória da Conquista, BA"
    for name in ("Sítio", "Fazenda Santa Maria da Boa Esperança do Rio de Contas", "Fazenda " + "Comprida " * 15):
        shown, size, rest, small = paper._one_line(name, detail, 600)
        assert rest == detail and paper._width(shown, size, 700) + paper._width(rest, small, 400) <= 600
    assert shown.endswith("…")


def test_long_list_goes_to_other_pages_with_the_header_again(sheet):
    sheet.add(*[{**BASE, "quantity": str(n)} for n in range(1, 45)])
    out = sheet.emit().json()
    pages, text = _pdf_text(sheet.app.get(f"{sheet.url}/emitidas/{out['id']}/pdf").content)
    assert pages == 2 and "(continuação)" in text and "Folha 2 de 2" in text and text.count("Assinatura do cadastrado") == 1
    assert f"{sum(range(1, 45))} animais" in text


def test_last_emitted_can_be_copied_into_an_empty_sheet(sheet):
    sheet.add(BASE, TOUROS)
    sheet.emit()
    assert sheet.post("/copiar").status_code == 422  # só quando a relação está vazia
    for group in sheet.db().query(AreaLivestockGroup).all():
        sheet.post(f"/grupos/{group.id}/excluir")
    data = sheet.post("/copiar").json()["data"]
    assert data["totals"]["total"] == 384000.0 and data["places"][1]["groups"][0]["partner_name"] == "Maria Andrade"


def test_property_leaving_keeps_animals_and_client_leaving_erases_all(sheet):
    sheet.add(BASE)
    sheet.post("/marca", {"place": "perna", "side": "direita"})
    sheet.post("/declaracoes", [{"place": "Fazenda Água Limpa", "animals": "80"}])
    sheet.emit()
    prop = sheet.db().query(AreaLivestockGroup).one().property_id
    assert prop
    sheet.app.post(f"/sisgeo/imoveis/{prop}/excluir", data={"csrf_token": sheet.csrf})
    page = area_livestock.overview(sheet.db(), 1, sheet.client)["places"]
    assert page[0]["name"] == "Fazenda Água Limpa" and page[0]["declaration"]["animals"] == 80
    sheet.app.post(f"/sisgeo/clientes/{sheet.client}/excluir", data={"csrf_token": sheet.csrf})
    for model in (AreaLivestockGroup, AreaLivestockSheet, AreaLivestockDeclaration, AreaLivestockDocument):
        assert sheet.db().query(model).count() == 0


def test_other_people_do_not_reach_the_sheet(sheet, monkeypatch):
    sheet.add(BASE)
    out = sheet.emit().json()
    files = [f"{sheet.url}/emitidas/{out['id']}/pdf", f"{sheet.url}/marca"]
    sheet.csrf = sheet.app.post("/test-session", params={"email": OTHER}).json()["csrf_token"]
    assert sheet.app.get(sheet.url).status_code in (302, 303)
    assert sheet.post("/salvar", BASE).status_code == 403 and all(sheet.app.get(url).status_code == 403 for url in files)
    # mesmo com o módulo liberado, o cliente de outra pessoa não aparece
    from app.web import routes

    monkeypatch.setattr(routes, "_area_analysis_denied", lambda user: None)
    monkeypatch.setattr(routes, "_require_sisgeo", lambda request, user: None)
    assert sheet.app.get(sheet.url).status_code in (302, 303)
    assert sheet.post("/salvar", BASE).status_code == 422 and all(sheet.app.get(url).status_code == 404 for url in files)


def _paper_photo(size=(1200, 900), ink=(40, 60, 160), line=True) -> bytes:
    """Foto de mentira: marca a caneta azul numa folha com sombra e uma linha preta impressa por cima."""
    import numpy as np
    from PIL import ImageDraw

    sheet = Image.new("RGB", size, (240, 237, 228))
    pen = ImageDraw.Draw(sheet)
    if line:
        pen.line([(0, 560), (size[0], 560)], fill=(35, 35, 35), width=7)
    if ink:
        pen.line([(420, 250), (420, 650), (560, 650)], fill=ink, width=10)
        pen.ellipse([620, 330, 820, 650], outline=ink, width=10)
    shade = np.linspace(1, 0.65, size[0])[None, :, None]
    out = io.BytesIO()
    Image.fromarray((np.asarray(sheet) * shade).astype("uint8")).save(out, "JPEG", quality=85)
    return out.getvalue()


def test_brand_photo_becomes_a_clean_drawing(sheet):
    import base64

    data = {"place": "perna", "side": "direita"}
    files = {"imagem": ("papel.jpg", _paper_photo(), "image/jpeg")}
    reply = sheet.post("/marca/desenho", {}, files).json()
    drawing = Image.open(io.BytesIO(base64.b64decode(reply["image"].split(",")[1]))).convert("L")
    assert 0.9 < drawing.width / drawing.height < 1.1  # recortado na marca (400 x 400), na proporção do papel
    assert drawing.getpixel((drawing.width // 2, 12)) > 200 and drawing.histogram()[0] > 5000  # traço preto em fundo branco
    assert drawing.getpixel((drawing.width * 3 // 4, int(drawing.height * 0.775))) > 200  # a linha impressa dentro do círculo saiu
    assert sheet.app.get(sheet.url + "/marca").status_code == 404  # conferir não grava

    turned = sheet.post("/marca/desenho", {"turns": 1}, {"imagem": ("p.jpg", _paper_photo(line=False), "image/jpeg")}).json()
    assert turned["ok"]
    assert sheet.post("/marca", {**data, "digital": True}, files).json()["ok"]
    saved = Image.open(io.BytesIO(sheet.app.get(sheet.url + "/marca").content)).convert("L")
    assert saved.size == drawing.size

    blank = sheet.post("/marca/desenho", {}, {"imagem": ("b.jpg", _paper_photo(ink=None, line=False), "image/jpeg")})
    assert blank.status_code == 422 and "use a foto" in blank.json()["message"]
    assert sheet.post("/marca/desenho", {}).status_code == 422


def test_client_caf_can_be_deleted_from_the_window(sheet, monkeypatch):
    from app.services import document_reader

    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: "CADASTRO NACIONAL DA AGRICULTURA FAMILIAR - CAF\nSituação: ATIVA\n")
    saved = sheet.app.post("/sisgeo/caf/upload", data={"csrf_token": sheet.csrf, "client_id": sheet.client}, files={"arquivo": ("caf.pdf", b"%PDF-1.4\n%%EOF", "application/pdf")})
    assert saved.status_code == 200, saved.text
    url = f"/sisgeo/clientes/{sheet.client}/caf"
    assert sheet.app.get(url + "/comprovante").status_code == 200
    assert sheet.app.post(url + "/excluir", data={"csrf_token": "errado"}).status_code == 403
    assert sheet.app.post("/sisgeo/clientes/9999/caf/excluir", data={"csrf_token": sheet.csrf}).status_code == 404
    assert sheet.app.post(url + "/excluir", data={"csrf_token": sheet.csrf}).json() == {"ok": True, "data": None}
    assert sheet.app.get(url + "/comprovante").status_code == 404 and sheet.app.get(url).json()["data"] is None
    assert sheet.app.get(f"/sisgeo/clientes/{sheet.client}/semoventes").status_code == 200  # o cliente continua


def test_menu_page_lists_clients_and_opens_the_sheet(sheet):
    empty = sheet.app.post("/sisgeo/clientes/salvar", data={"csrf_token": sheet.csrf, "name": "Ana Sem Animais"}).json()["id"]
    sheet.add(BASE, GARROTES, TOUROS)
    sheet.emit()
    page = sheet.app.get("/sisgeo/semoventes")
    assert page.status_code == 200 and 'href="/sisgeo/semoventes" aria-current="page"' in page.text
    assert page.text.index(f'href="{sheet.url}"') < page.text.index(f'href="/sisgeo/clientes/{empty}/semoventes"')  # quem tem animais vem primeiro
    for piece in ("112 animais", "R$ 486.000,00", "2 imóveis", "PDF de ", "Ainda não montada", "123.456.789-09"):
        assert piece in page.text, piece
    assert 'href="/sisgeo/semoventes" aria-label="Voltar aos semoventes"' in sheet.app.get(sheet.url).text
    assert 'aria-label="Voltar ao cliente"' in sheet.app.get(sheet.url + "?de=cliente").text


# --------------------------------------------------------------------------- desenho da marca pelo telefone

def _drawing(ink="black"):
    from PIL import ImageDraw

    image = Image.new("RGB", (300, 200), "white")
    ImageDraw.Draw(image).line([(30, 30), (270, 170)], fill=ink, width=18)
    out = io.BytesIO()
    image.save(out, "PNG")
    return {"imagem": ("marca.png", out.getvalue(), "image/png")}


@pytest.fixture
def phone(sheet):
    from app.web import brand_links as web

    sheet.app.app.include_router(web.router)
    return sheet


def test_client_draws_the_brand_by_link_and_it_waits_for_review(phone):
    link = phone.post("/marca/link").json()
    path = "/marca/" + link["url"].rsplit("/", 1)[1]
    assert "<svg" in link["qr"] and phone.post("/marca/link").json()["url"] == link["url"]  # QR Code e link enviado são o mesmo
    assert phone.app.get(phone.url + "/marca/recebida").json()["received"] is None

    phone.app.cookies.clear()  # o telefone do cliente não tem login
    page = phone.app.get(path)
    assert page.status_code == 200 and "João, use" in page.text and "da Silva" not in page.text and "123.456" not in page.text
    assert page.headers["cache-control"] == "private, no-store"
    assert "vazio" in phone.app.post(path, files=_drawing("white")).json()["message"]
    assert phone.app.post(path, files={"imagem": ("x.png", b"<svg/>", "image/png")}).status_code == 422
    assert phone.app.post(path, files=_drawing()).json() == {"ok": True}
    assert phone.app.post(path[:-1] + ("A" if path[-1] != "A" else "B"), files=_drawing()).status_code == 404
    assert phone.app.get("/marca/1-abc").status_code == 404

    phone.csrf = phone.app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    got = phone.app.get(phone.url + "/marca/recebida").json()["received"]
    assert phone.app.get(phone.url + "/marca").status_code == 404  # chegou, mas ainda não é a marca
    drawn = phone.app.get(f"{phone.url}/marca/recebida/{got['id']}").content
    use = {"place": "perna", "side": "direita", "link_id": got["id"]}
    assert "outro desenho" in phone.post("/marca", {**use, "link_version": got["version"] - 1}).json()["message"]  # só salva o que foi conferido
    brand = phone.post("/marca", {**use, "link_version": got["version"]}).json()["data"]["brand"]
    assert brand["version"] == 1 and brand["received"] is None
    assert phone.app.get(phone.url + "/marca").content == drawn
    assert phone.app.get(path).status_code == 410 and phone.app.post(path, files=_drawing()).status_code == 422  # link usado não aceita outro
    assert phone.post("/marca", {"place": "perna", "side": "direita", "link_id": got["id"]}).status_code == 422


def test_discarded_drawing_reopens_the_link_and_old_links_expire(phone):
    from datetime import timedelta

    from app.models import AreaLivestockBrandLink

    path = "/marca/" + phone.post("/marca/link").json()["url"].rsplit("/", 1)[1]
    phone.app.post(path, files=_drawing())
    got = phone.app.get(phone.url + "/marca/recebida").json()["received"]["id"]
    assert phone.post(f"/marca/recebida/{got}/descartar").json()["data"]["brand"]["received"] is None
    assert phone.app.post(path, files=_drawing()).status_code == 200
    db = phone.db()
    db.query(AreaLivestockBrandLink).one().expires_at -= timedelta(days=30)
    db.commit()
    assert phone.app.get(path).status_code == 410 and "venceu" in phone.app.get(path).text

    # outra pessoa do SiSGeo não chega ao desenho; excluir o cliente apaga o link
    phone.app.post("/test-session", params={"email": OTHER})
    assert phone.app.get(f"{phone.url}/marca/recebida/{got}").status_code in (302, 303, 403, 404)
    phone.csrf = phone.app.post("/test-session", params={"email": ADMIN}).json()["csrf_token"]
    phone.app.post(f"/sisgeo/clientes/{phone.client}/excluir", data={"csrf_token": phone.csrf})
    assert phone.app.get(path).status_code == 404


def test_brand_page_opens_without_login():
    from app.core.path_access import is_public_web_prefix

    assert is_public_web_prefix("/marca/1-abc") and not is_public_web_prefix("/marcas")


def test_brand_place_names_cover_the_six_points_of_the_drawing():
    """O desenho do Nelore tem seis pontos; o documento escreve cada um por extenso, com o lado certo."""
    from app.models.area_livestock import AreaLivestockSheet
    from app.services.area_livestock import PLACES, brand_label

    assert set(PLACES) == {"cara", "pescoco", "paleta", "costela", "quarto", "perna"}
    label = lambda place, side: brand_label(AreaLivestockSheet(brand_place=place, brand_side=side))  # noqa: E731
    assert label("quarto", "esquerda") == "quarto esquerdo"
    assert label("pescoco", "direita") == "pescoço direito"
    assert label("costela", "esquerda") == "costela esquerda"
    assert label("cara", "direita") == "cara, lado direito"
    assert label("perna", "direita") == "perna direita"


def test_brand_can_be_valid_only_for_some_categories(sheet):
    """Vale para: a marca vale para todos os animais ou só para as categorias escolhidas, e o documento diz quais."""
    sheet.add(BASE, GARROTES)
    out = sheet.post("/marca", {"place": "perna", "side": "esquerda", "brand_for": ["Garrotes", "Garrotes", "x|y", ""]}).json()
    assert out["ok"] and out["data"]["brand"]["for"] == ["Garrotes"]
    out = sheet.emit().json()
    pdf = sheet.app.get(f"{sheet.url}/emitidas/{out['id']}/pdf")
    _, text = _pdf_text(pdf.content)
    assert "Os animais das categorias garrotes apresentam marca" in " ".join(text.split())
    out = sheet.post("/marca", {"place": "perna", "side": "esquerda", "brand_for": []}).json()
    assert out["data"]["brand"]["for"] == []
