from tests.test_context_gate import client, env  # noqa: F401 (fixtures HTTP isoladas)

from jinja2 import ChoiceLoader, DictLoader

from app.services import help_center
from app.core.permissions_catalog import PAGE_PRODUCTION
from app.web import routes
from tests.test_stock_assistant import _route_env


def test_documentation_search_respects_permissions_and_unknown_topics():
    entries = help_center.visible_articles(lambda _: True)
    assert len(entries) >= 10 and all(a['answer'] and a['path'].startswith('/') for a in entries)
    result = help_center.search_articles('classificar lote café', lambda _: True)
    assert any(a['path'] == '/producao/classificacao' for a in result['artigos'])
    denied = help_center.search_articles('classificar lote café', lambda code: code != PAGE_PRODUCTION)
    assert all(not a['path'].startswith('/producao') for a in denied['artigos'])
    assert not help_center.search_articles('xyzabc123', lambda _: True)['artigos']


def test_help_tool_is_available_in_both_channels(monkeypatch):
    routes, db, user, scope, *_ = _route_env(monkeypatch, [])
    calls = []
    def fake_run(history, assistant, **kwargs):
        calls.append(assistant.call_tool('consultar_ajuda_sisfarm', '{"assunto":"colheita"}'))
        return {'resposta': 'Confira a Central de ajuda.'}
    monkeypatch.setattr(routes, 'run_farm_assistant', fake_run)
    routes._assistant_turn(db, user, routes._repository(db), scope, None, 'onde registro colheita?')
    routes._assistant_turn(db, user, routes._repository(db), scope, None, 'onde registro colheita?', title_prefix='WhatsApp · ')
    assert len(calls) == 2 and all('artigos' in result for result in calls)
    db.close()


def test_page_renders_documentation_without_raw_html():
    environment = routes.templates.env.overlay(loader=ChoiceLoader([
        DictLoader({'base.html': '{% block content %}{% endblock %}'}), routes.templates.env.loader]))
    entries = help_center.visible_articles(lambda _: True)
    page = environment.get_template('help_center.html').render(help_articles=entries)
    assert 'Perguntas frequentes' in page and 'Como registrar uma colheita?' in page
    assert 'href="/ajuda/artigos/registrar-colheita"' in page and '<!-- path:' not in page


def test_pilot_search_and_assistant_use_the_same_destination():
    query = 'como registrar a colheta'
    visible = help_center.visible_articles(lambda _: True)
    first = help_center.ranked_articles(query, visible)[0]
    assert first['slug'] == 'registrar-colheita'
    answer = help_center.assistant_results(query, lambda _: True, lambda _: True, 'https://example.test')['artigos'][0]
    assert answer['steps'] == first['steps']
    assert answer['url'] == 'https://example.test/ajuda/artigos/registrar-colheita'
    assert answer['pagina'].endswith('/producao/colheitas/nova')
    reader = help_center.assistant_results(query, lambda _: True, lambda _: False, 'https://example.test')
    assert 'pagina' not in reader['artigos'][0]


def test_help_pages_work_before_farm_selection_and_protect_media(client):
    assert client.get('/ajuda/artigos/recuperar-acesso').status_code == 200
    assert client.get('/ajuda/artigos/registrar-colheita').headers['location'] == '/login'
    assert client.get('/ajuda/midias/registrar-colheita/colheita.gif').headers['location'] == '/login'
    client.post('/test-session')
    for url in ('/ajuda', '/ajuda/trilhas/primeiros-passos', '/ajuda/busca?q=colheita', '/ajuda/artigos/registrar-colheita'):
        response = client.get(url)
        assert response.status_code == 200 and 'class="cg-ghost' not in response.text
    assert client.get('/ajuda/artigos/desconhecido').status_code == 404
    assert client.get('/ajuda/midias/registrar-colheita/email.webp').status_code == 404


def test_reader_permissions_filter_search_related_and_article(client, monkeypatch):
    monkeypatch.setattr(routes, 'permission_codes_for_user', lambda *_: frozenset({'page.productive_unit'}))
    client.post('/test-session')
    assert client.get('/ajuda/artigos/registrar-colheita').status_code == 404
    assert client.get('/ajuda/midias/registrar-colheita/colheita.gif').status_code == 404
    page = client.get('/ajuda/artigos/cadastrar-talhao').text
    assert '/ajuda/artigos/registrar-colheita' not in page and 'O registro exige acesso' in page
    assert '/ajuda/artigos/registrar-colheita' not in client.get('/ajuda/busca?q=colheita').text


def test_all_catalogued_media_are_present_and_within_budget():
    from PIL import Image
    for article in help_center.articles():
        for media in article.get('media', ()):
            path = help_center.HELP_ROOT / 'midias' / article['slug'] / media['file']
            with Image.open(path) as image:
                if path.suffix == '.gif':
                    assert image.n_frames > 1 and path.stat().st_size < 1_500_000
                else:
                    assert image.format == 'WEBP' and path.stat().st_size < 200_000
