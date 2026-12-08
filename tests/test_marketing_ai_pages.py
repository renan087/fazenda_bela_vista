"""Páginas públicas do SiSFarm Marketing AI (verificação de marca do Google)."""
import re

import httpx
from fastapi.testclient import TestClient

from app.main import app
from app.services.asaas_environment import app_public_base

PAGES = ("/marketing-ai", "/marketing-ai/privacidade", "/marketing-ai/termos")


class LocalTestClient(TestClient):
    send = httpx.Client.send


def _client():
    return LocalTestClient(app, base_url=app_public_base(), follow_redirects=False)


def test_paginas_abrem_sem_login_com_texto_no_html():
    client = _client()
    for path in PAGES:
        response = client.get(path)
        assert response.status_code == 200, path
        assert "text/html" in response.headers["content-type"]
        html = response.text
        assert "SiSFarm Marketing AI" in html
        assert "<script" not in html  # conteúdo legível sem JavaScript
        for link in PAGES:
            assert f'href="{link}"' in html, (path, link)
        assert client.head(path).status_code == 200


def test_paginas_nao_tem_bloqueio_de_robos_e_aceitam_googlebot():
    client = _client()
    for path in PAGES:
        response = client.get(path, headers={"User-Agent": "Mozilla/5.0 (compatible; Googlebot/2.1)"})
        assert response.status_code == 200
        assert "noindex" not in response.headers.get("X-Robots-Tag", "")
        assert 'name="robots"' not in response.text


def test_conteudo_exigido_pelo_google():
    client = _client()
    home = client.get("/marketing-ai").text
    assert "Google Ads API" in home and "Google Analytics API" in home
    assert "imagens íntimas não consensuais (NCII)" in home and "non-consensual intimate imagery (NCII)" in home
    assert "Finalidade:" in home
    privacy = client.get("/marketing-ai/privacidade").text
    for trecho in ("Anthropic", "Uso Limitado", "não há exclusão automática", "myaccount.google.com/permissions", "LGPD"):
        assert trecho in privacy, trecho
    terms = client.get("/marketing-ai/termos").text
    assert "imagens íntimas" in terms
    assert "Termos de Serviço das APIs do Google" in terms


def test_paginas_nao_expoem_detalhes_internos():
    client = _client()
    for path in PAGES:
        text = client.get(path).text.lower()
        for termo in ("cloud run", "firestore", "mcp", "haiku", "sonnet", "secret manager", "r$"):
            assert termo not in text, (path, termo)
        assert not re.search(r"\b\d{3}-\d{3}-\d{4}\b", text)  # ID de conta do Google Ads


def test_dominio_sem_app_redireciona_para_o_endereco_publico():
    client = LocalTestClient(app, base_url="https://sisfarm.com.br", follow_redirects=False)
    response = client.get("/marketing-ai/privacidade")
    assert response.status_code == 301
    assert response.headers["Location"] == f"{app_public_base()}/marketing-ai/privacidade"
