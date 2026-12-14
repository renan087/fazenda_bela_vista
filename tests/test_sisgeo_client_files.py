"""Documentos pessoais guardados na ficha do cliente: quem vê, o que fica e o que some."""
import io

from PIL import Image

from tests.test_area_analysis import ADMIN, OTHER, area_app  # noqa: F401

PDF = b"%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF"


def _photo(size=(3000, 1200)) -> bytes:
    out = io.BytesIO()
    exif = Image.Exif()
    exif[0x010E] = "segredo"
    Image.new("RGB", size, "#88aa77").save(out, "PNG", exif=exif)
    return out.getvalue()


def _login(app, email=ADMIN) -> str:
    return app.post("/test-session", params={"email": email}).json()["csrf_token"]


def _client(out: dict) -> dict:
    return next(c for c in out["data"]["clients"] if c["id"] == out["id"])


def test_documents_are_kept_with_the_client_and_can_be_downloaded(area_app):  # noqa: F811
    csrf = _login(area_app)
    out = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "João da Silva", "documento_nome": ["CNH", "CNH"]},
                        files=[("documento", ("frente.png", _photo(), "image/png")), ("documento", ("verso.pdf", PDF, "application/pdf"))]).json()
    front, back = _client(out)["files"]
    assert (front["name"], front["pdf"], back["name"], back["pdf"]) == ("CNH", False, "CNH (2)", True)
    url = f"/sisgeo/clientes/{out['id']}/documentos"

    got = area_app.get(f"{url}/{front['id']}")
    assert got.headers["content-type"] == "image/jpeg" and got.headers["content-disposition"].startswith("attachment")
    assert "Jo%C3%A3o" in got.headers["content-disposition"] and got.headers["cache-control"] == "private, no-store"
    image = Image.open(io.BytesIO(got.content))
    assert max(image.size) == 2400 and b"segredo" not in got.content
    seen = area_app.get(f"{url}/{back['id']}?ver=1")
    assert seen.content == PDF and seen.headers["content-disposition"].startswith("inline")

    # trocar o nome e o arquivo, sem criar outro
    changed = area_app.post(url, data={"csrf_token": csrf, "nome": "Comprovante", "documento_id": front["id"]}, files={"arquivo": ("c.pdf", PDF, "application/pdf")}).json()
    names = [f["name"] for c in changed["data"]["clients"] if c["id"] == out["id"] for f in c["files"]]
    assert names == ["Comprovante", "CNH (2)"] and area_app.get(f"{url}/{front['id']}").content == PDF
    assert area_app.post(f"{url}/{back['id']}/excluir", data={"csrf_token": csrf}).status_code == 200
    assert area_app.get(f"{url}/{back['id']}").status_code == 404

    # excluir o cliente apaga os arquivos
    assert area_app.post(f"/sisgeo/clientes/{out['id']}/excluir", data={"csrf_token": csrf}).status_code == 200
    assert area_app.get(f"{url}/{front['id']}").status_code == 404


def test_bad_file_saves_nothing(area_app):  # noqa: F811
    csrf = _login(area_app)
    bad = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana", "documento_nome": "CNH"}, files={"documento": ("x.jpg", b"<script>", "image/jpeg")})
    assert bad.status_code == 422 and "não abre" in bad.json()["message"]
    ok = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana"}).json()
    assert len(ok["data"]["clients"]) == 1 and _client(ok)["files"] == []
    assert area_app.post(f"/sisgeo/clientes/{ok['id']}/documentos", data={"csrf_token": csrf, "nome": "RG"}).status_code == 422


def test_document_of_one_client_does_not_open_through_another(area_app):  # noqa: F811
    csrf = _login(area_app)
    out = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Ana", "documento_nome": "RG"}, files={"documento": ("a.pdf", PDF, "application/pdf")}).json()
    other = area_app.post("/sisgeo/clientes/salvar", data={"csrf_token": csrf, "name": "Bruno"}).json()["id"]
    doc = _client(out)["files"][0]["id"]
    assert area_app.get(f"/sisgeo/clientes/{other}/documentos/{doc}").status_code == 404
    assert area_app.post(f"/sisgeo/clientes/{other}/documentos/{doc}/excluir", data={"csrf_token": csrf}).status_code == 422
    _login(area_app, OTHER)
    assert area_app.get(f"/sisgeo/clientes/{out['id']}/documentos/{doc}").status_code in (302, 303, 403, 404)
