"""Testes unitários da leitura automatizada de documentos do cliente (CNH, RG, Cartão CNPJ, comprovante)."""
from __future__ import annotations

import io

import pytest
from PIL import Image

from app.services import client_doc_reader as cdr

VALID_CPF = "52998224725"
VALID_CNPJ = "11222333000181"


def _sample_jpeg() -> bytes:
    img = Image.new("RGB", (600, 400), color=(240, 240, 240))
    buf = io.BytesIO()
    img.save(buf, format="JPEG")
    return buf.getvalue()


def test_read_client_document_cnh_photo_sanitizes_and_validates():
    calls = []

    def fake_haiku(payload_bytes, media_type, *, is_pdf, settings=None):
        calls.append((media_type, is_pdf, len(payload_bytes)))
        return {
            "document_type": "CNH",
            "name": "JOÃO DA SILVA PEREIRA",
            "document": "529.982.247-25",
            "birth_date": "1985-04-20",
            "phone": "77 99988-7766",
            "email": "JOAO@FAZENDA.COM.BR",
            "state": "ba",
            "city": "PLANALTO",
            "postal_code": "45190000",
        }

    res = cdr.read_client_document(_sample_jpeg(), "cnh_frente.jpg", content_type="image/jpeg", ai_caller=fake_haiku)
    assert res["engine"] == "haiku"
    assert res["document_type"] == "CNH"
    assert res["fields"]["name"] == "João da Silva Pereira"
    assert res["fields"]["document"] == VALID_CPF
    assert res["fields"]["document_label"] == "529.982.247-25"
    assert res["fields"]["birth_date"] == "1985-04-20"
    assert res["fields"]["birth_date_label"] == "20/04/1985"
    assert res["fields"]["phone"] == "(77) 99988-7766"
    assert res["fields"]["email"] == "joao@fazenda.com.br"
    assert res["fields"]["postal_code"] == "45190-000"
    assert res["fields"]["state"] == "BA"
    assert res["fields"]["city"] == "Planalto"
    assert "Nome" in res["filled_labels"]
    assert "CPF/CNPJ" in res["filled_labels"]
    assert calls[0][0] == "image/jpeg" and calls[0][1] is False


def test_read_client_document_discards_invalid_cpf_and_invalid_uf():
    def fake_haiku(payload_bytes, media_type, *, is_pdf, settings=None):
        return {
            "document_type": "RG / CIN",
            "name": "MARIA SOUZA",
            "document": "123.456.789-00",  # CPF inválido -> deve ser descartado!
            "birth_date": "31/02/1990",    # data inválida -> descartada!
            "state": "XX",                 # UF inválida -> descartada!
        }

    res = cdr.read_client_document(_sample_jpeg(), "rg.png", ai_caller=fake_haiku)
    assert res["fields"]["name"] == "Maria Souza"
    assert res["fields"]["document"] == ""
    assert res["fields"]["birth_date"] == ""
    assert res["fields"]["state"] == ""


def test_read_client_document_local_pdf_avoids_ai_call(monkeypatch):
    from app.services import document_reader

    cnpj_txt = (
        "REPÚBLICA FEDERATIVA DO BRASIL\n"
        "CADASTRO NACIONAL DA PESSOA JURÍDICA\n"
        "11.222.333/0001-81\n"
        "NOME EMPRESARIAL\n"
        "FAZENDA BELA VISTA AGROPECUARIA LTDA\n"
        "LOGRADOURO\n"
        "RODOVIA BA 262 KM 10\n"
        "NÚMERO\n"
        "S/N\n"
        "BAIRRO/DISTRITO\n"
        "ZONA RURAL\n"
        "CEP\n"
        "45.190-000\n"
        "MUNICÍPIO\n"
        "PLANALTO\n"
        "UF\n"
        "BA\n"
    )
    monkeypatch.setattr(document_reader, "pdf_text", lambda _b: cnpj_txt)

    def should_not_call(*_a, **_kw):
        raise AssertionError("Não deveria chamar Haiku quando PDF local já resolveu")

    res = cdr.read_client_document(b"%PDF-1.4\n%%EOF", "cartao_cnpj.pdf", ai_caller=should_not_call)
    assert res["engine"] == "local"
    assert res["document_type"] == "Cartão CNPJ"
    assert res["fields"]["document"] == VALID_CNPJ
    assert res["fields"]["name"] == "Fazenda Bela Vista Agropecuaria LTDA"
    assert res["fields"]["postal_code"] == "45190-000"
    assert res["fields"]["city"] == "Planalto"
    assert res["fields"]["state"] == "BA"


def test_read_client_document_rejects_corrupt_or_empty():
    with pytest.raises(cdr.ClientDocReaderError) as exc1:
        cdr.read_client_document(b"", "vazio.jpg")
    assert exc1.value.status_code == 422

    with pytest.raises(cdr.ClientDocReaderError) as exc2:
        cdr.read_client_document(b"nao e imagem nem pdf", "lixo.jpg")
    assert exc2.value.status_code == 422


def test_haiku_call_only_uses_parameters_the_installed_sdk_accepts(monkeypatch):
    """A leitura por foto falhava sempre: a chamada levava um parâmetro que o SDK não aceita mais."""
    import inspect
    from types import SimpleNamespace

    import anthropic
    from anthropic.resources.messages import Messages

    sent = {}

    def create(**params):
        inspect.signature(Messages.create).bind(None, **params)
        sent.update(params)
        block = SimpleNamespace(type="tool_use", name="extrair_dados_cliente", input={"document_type": "RG", "name": "JOSE LIMA", "document": VALID_CPF})
        return SimpleNamespace(content=[SimpleNamespace(type="thinking"), block])

    monkeypatch.setenv("ANTHROPIC_API_KEY", "teste")
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kw: SimpleNamespace(messages=SimpleNamespace(create=create)))
    res = cdr.read_client_document(_sample_jpeg(), "rg.jpg", content_type="image/jpeg")
    assert res["fields"]["name"] == "Jose Lima"
    assert "haiku" in sent["model"]
    assert not {"temperature", "top_p", "top_k"} & set(sent)


def test_client_window_grows_reads_and_fills_with_animation():
    from pathlib import Path

    js = Path("app/static/js/sisgeo_imovel.js").read_text(encoding="utf-8")
    css = Path("app/static/css/sisgeo_imovel.css").read_text(encoding="utf-8")
    for state in ("pronto", "solta", "lendo", "feito"):
        assert f"data-est={state}]" in css
    assert "/sisgeo/clientes/ler-documento" in js and "decifraCampo" in js
    assert "prefers-reduced-motion" in css


def _read(**fields):
    return cdr.read_client_document(_sample_jpeg(), "doc.jpg", content_type="image/jpeg", ai_caller=lambda *a, **k: fields)["fields"]


def test_cnh_brings_number_expiry_and_the_identity_printed_on_it():
    got = _read(document_type="CNH", name="ANA LIMA", document=VALID_CPF, id_doc_type="cnh", id_doc_number="0123 4567 890", id_doc_expiry="10/05/2031", id_doc_rg="1234567", id_doc_issuer="SSP BA", city="VITORIA DA CONQUISTA", state="BA")
    assert got["city"] == "" and got["state"] == ""  # local de emissão não é endereço
    assert (got["id_doc_type"], got["id_doc_number"], got["id_doc_expiry"]) == ("cnh", "01234567890", "10/05/2031")
    assert (got["id_doc_rg"], got["id_doc_issuer"], got["id_doc_issuer_state"]) == ("1234567", "SSP", "BA")


def test_id_document_keeps_only_what_the_type_has_and_drops_doubtful_numbers():
    rg = _read(document_type="RG", name="ANA LIMA", document=VALID_CPF, id_doc_type="rg", id_doc_number="12.345.678-9", id_doc_expiry="10/05/2031", id_doc_rg="999", id_doc_issuer="SSP", id_doc_issuer_state="SP")
    assert rg["id_doc_number"] == "12.345.678-9" and rg["id_doc_issuer"] == "SSP" and rg["id_doc_issuer_state"] == "SP"
    assert rg["id_doc_expiry"] == "" and rg["id_doc_rg"] == ""
    # o CPF impresso na CNH não vira número da CNH; sem mais nada, o tipo também não entra
    assert _read(document_type="CNH", name="ANA LIMA", document=VALID_CPF, id_doc_type="cnh", id_doc_number=VALID_CPF)["id_doc_type"] == ""
    assert _read(document_type="Conta de luz", name="ANA LIMA", id_doc_type="", id_doc_number="555")["id_doc_number"] == ""


def test_screen_and_server_agree_on_the_document_types():
    import re
    from pathlib import Path

    from app.services.area_records import ID_DOC_TYPES

    js = Path("app/static/js/sisgeo_imovel.js").read_text(encoding="utf-8")
    block = js[js.index("const DOCS = {"):js.index("const CH_ID")]
    screen = {m[1]: set(re.findall(r"'(\w+)'", m[2])) for m in re.finditer(r"^\s{4}(\w+): \{.*tem: \[([^\]]*)\]", block, re.M)}
    assert screen == {kind: set(has) for kind, (_, has) in ID_DOC_TYPES.items()}
    assert set(cdr._TOOL_SPEC["input_schema"]["properties"]["id_doc_type"]["enum"]) == {"", *ID_DOC_TYPES}
