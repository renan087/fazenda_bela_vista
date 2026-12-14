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
