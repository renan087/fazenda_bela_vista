from tests.test_context_gate import client, env  # noqa: F401 (fixtures HTTP isoladas)

from app.core.permissions_catalog import PAGE_FINANCE, PAGE_PRODUCTION
from app.services import help_center
from app.web import routes
from tests.test_stock_assistant import _route_env


def test_all_36_articles_are_complete_and_valid():
    entries = help_center.articles()
    assert len(entries) == 36
    for a in entries:
        assert a["title"] and a["summary"] and a["menu_path"]
        assert a["path"].startswith("/")
        assert len(a["steps_rich"]) >= 2, f"Artigo sem passos suficientes: {a['slug']}"
        assert a["result"], f"Artigo sem resultado: {a['slug']}"
        assert a["faq"], f"Artigo sem problemas comuns: {a['slug']}"
        assert a["media"], f"Artigo sem captura de tela: {a['slug']}"


def test_documentation_search_respects_permissions_synonyms_and_unknown_topics():
    entries = help_center.visible_articles(lambda _: True)
    assert len(entries) >= 30 and all(a["answer"] and a["path"].startswith("/") for a in entries)

    # Sinônimos e linguagem do campo
    for query, expected_slug in (
        ("classificar lote café", "classificar-cafe"),
        ("vender café", "registrar-venda"),
        ("choveu 20mm", "registrar-chuva"),
        ("importar laudo pdf solo", "analise-de-solo"),
        ("nf nota fiscal", "notas-fiscais"),
        ("assinar contrato digital", "assinatura-digital"),
        ("dar baixa no diesel", "movimentar-estoque"),
        ("boleto contas pagar", "contas-pagar-receber"),
    ):
        result = help_center.search_articles(query, lambda _: True)
        slugs = [a["slug"] for a in result["artigos"]]
        assert expected_slug in slugs, f"Esperado {expected_slug} para {query!r}, veio {slugs}"

    denied = help_center.search_articles("classificar lote café", lambda code: code != PAGE_PRODUCTION)
    assert all(not a["path"].startswith("/producao") for a in denied["artigos"])
    assert not help_center.search_articles("xyzabc123", lambda _: True)["artigos"]


def test_help_tool_and_catalog_are_available_in_both_channels(monkeypatch):
    routes, db, user, scope, *_ = _route_env(monkeypatch, [])
    calls = []
    prompts = []

    def fake_run(history, assistant, **kwargs):
        prompts.append(assistant.instructions())
        calls.append(assistant.call_tool("consultar_ajuda_sisfarm", '{"assunto":"registrar colheita"}'))
        return {"resposta": "Confira a Central de ajuda."}

    monkeypatch.setattr(routes, "run_farm_assistant", fake_run)
    routes._assistant_turn(db, user, routes._repository(db), scope, None, "onde registro colheita?")
    routes._assistant_turn(db, user, routes._repository(db), scope, None, "onde registro colheita?", title_prefix="WhatsApp · ")
    assert len(calls) == 2
    assert all("artigos" in result and result["artigos"][0]["caminho_menu"] for result in calls)
    assert all("4) GUIA o usuário passo a passo no SiSFarm" in p and "Mapa dos tutoriais disponíveis" in p for p in prompts)
    db.close()


def test_help_knowledge_is_shared_with_pezinho():
    entries = help_center.visible_articles(lambda _: True)
    topics = help_center.topics(entries)
    assert sum(t["count"] for t in topics) == len(entries) == len(help_center.articles())
    catalog = help_center.assistant_catalog_summary(lambda _: True)
    assert "Registrar a colheita do dia" in catalog and "Dúvidas frequentes" in catalog
    assert "suporte@sisfarm.com.br" in catalog and "48 horas" in catalog and "99841-3226" in catalog
    answer = help_center.assistant_results("como falo com o suporte", lambda _: True, lambda _: True, "https://x.test")
    assert answer["suporte"]["email"] == "suporte@sisfarm.com.br"
    assert any("48 horas" in f["resposta"] for f in answer["duvidas_frequentes"])
    colheita = help_center.assistant_results("registrar colheita", lambda _: True, lambda _: True, "https://x.test")
    assert colheita["artigos"][0]["titulo_simples"] == "Registrar a colheita do dia"
    assert any(f["tutorial"].endswith("/registrar-colheita") for f in colheita["duvidas_frequentes"])


def test_standalone_layout_metrics_and_ratings(client):
    token = client.post("/test-session").json()["csrf_token"]
    home = client.get("/ajuda").text
    assert 'class="hc-top"' in home and "sf-row" not in home and "Voltar ao SiSFarm" in home
    assert "Como podemos ajudar hoje?" in home and "suporte@sisfarm.com.br" in home and "Dúvidas frequentes" in home
    assert client.get("/ajuda?assunto=colheita").text.count("hc-row-lg") == 7

    for _ in range(2):
        client.get("/ajuda/busca?q=chuva")
    client.get("/ajuda/busca?q=xyzabc123")
    assert client.post("/ajuda/api/busca", data={"csrf_token": token, "q": "chuva", "slug": "registrar-chuva", "total": 2}).status_code == 204
    assert client.post("/ajuda/api/busca", data={"csrf_token": token, "q": "x", "slug": "nao-existe"}).status_code == 404
    client.get("/ajuda/artigos/registrar-venda")
    client.get("/ajuda/artigos/registrar-venda")  # recarregar não conta de novo
    home = client.get("/ajuda").text
    assert home.index("Registrar uma venda de café") < home.index("Registrar a colheita do dia")
    assert 'href="/ajuda/busca?q=chuva"' in home

    url = "/ajuda/artigos/registrar-chuva/avaliacao"
    assert client.post(url, data={"csrf_token": token, "util": "talvez"}).status_code == 404
    assert client.post(url, data={"csrf_token": token, "util": "nao", "motivo": "tela", "comentario": "Botão sumiu"}).json() == {"ok": True}
    assert client.post(url, data={"csrf_token": token, "util": "sim"}).status_code == 200
    assert "Mudar avaliação" in client.get("/ajuda/artigos/registrar-chuva").text


def test_pilot_search_and_assistant_use_the_same_destination():
    query = "como registrar a colheta"
    visible = help_center.visible_articles(lambda _: True)
    first = help_center.ranked_articles(query, visible)[0]
    assert first["slug"] == "registrar-colheita"
    answer = help_center.assistant_results(query, lambda _: True, lambda _: True, "https://example.test")["artigos"][0]
    assert answer["steps"] == first["steps"]
    assert answer["url"] == "https://example.test/ajuda/artigos/registrar-colheita"
    assert answer["pagina"].endswith("/producao/colheitas/nova")
    assert answer["caminho_menu"]
    reader = help_center.assistant_results(query, lambda _: True, lambda _: False, "https://example.test")
    assert "pagina" not in reader["artigos"][0]


def test_help_pages_redirects_suggestions_and_media_protection(client):
    assert client.get("/ajuda/artigos/recuperar-acesso").status_code == 200
    assert client.get("/ajuda/artigos/registrar-colheita").headers["location"] == "/login"
    assert client.get("/ajuda/midias/registrar-colheita/colheita.gif").headers["location"] == "/login"
    client.post("/test-session")
    for url in ("/ajuda", "/ajuda/trilhas/primeiros-passos", "/ajuda/busca?q=colheita", "/ajuda/artigos/registrar-colheita"):
        response = client.get(url)
        assert response.status_code == 200 and 'class="cg-ghost' not in response.text

    # Redirecionamento de slugs legados
    redir = client.get("/ajuda/artigos/alterar-perfil", follow_redirects=False)
    assert redir.status_code == 302 and redir.headers["location"] == "/ajuda/artigos/alterar-perfil-e-seguranca"

    # Sugestões instantâneas JSON
    sugg = client.get("/ajuda/api/sugestoes?q=chuva")
    assert sugg.status_code == 200
    assert any(item["url"].endswith("/registrar-chuva") for item in sugg.json()["items"])

    assert client.get("/ajuda/artigos/desconhecido").status_code == 404
    assert client.get("/ajuda/midias/registrar-colheita/email.webp").status_code == 404


def test_reader_permissions_filter_search_related_suggestions_and_article(client, monkeypatch):
    monkeypatch.setattr(routes, "permission_codes_for_user", lambda *_: frozenset({"page.productive_unit"}))
    client.post("/test-session")
    assert client.get("/ajuda/artigos/registrar-colheita").status_code == 404
    assert client.get("/ajuda/midias/registrar-colheita/colheita.gif").status_code == 404
    page = client.get("/ajuda/artigos/cadastrar-talhao").text
    assert "/ajuda/artigos/registrar-colheita" not in page and "peça ao administrador da fazenda a permissão de edição" in page
    assert "/ajuda/artigos/registrar-colheita" not in client.get("/ajuda/busca?q=colheita").text
    sugg = client.get("/ajuda/api/sugestoes?q=colheita").json()["items"]
    assert all(not item["url"].endswith("/registrar-colheita") for item in sugg)


def test_all_catalogued_media_are_present_and_within_budget():
    from PIL import Image

    for article in help_center.articles():
        for media in article.get("media", ()):
            path = help_center.HELP_ROOT / "midias" / article["slug"] / media["file"]
            assert path.exists(), f"Mídia ausente: {path}"
            with Image.open(path) as image:
                if path.suffix == ".gif":
                    assert image.n_frames > 1 and path.stat().st_size < 1_500_000
                else:
                    assert image.format == "WEBP" and path.stat().st_size < 200_000
