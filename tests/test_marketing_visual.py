"""Testes do editor visual de e-mails, Biblioteca de Cartões/Banners e personalização de réguas."""

from __future__ import annotations

import io
import httpx
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.db.base import Base
import app.models  # noqa: F401
from app.models.marketing import MarketingBanner, MarketingCard, MarketingLead, MarketingMessage
from app.services.marketing import campaigns, email_renderer, flows, library, messages


class _LocalTestClient(TestClient):
    send = httpx.Client.send


def _session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(bind=engine)
    return sessionmaker(bind=engine)()


def _sample_png(width: int = 1600, height: int = 600) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color=(68, 106, 54)).save(buf, format="PNG")
    return buf.getvalue()


def test_library_seeds_defaults_and_supports_card_crud():
    db = _session()
    cards = library.list_cards(db)
    banners = library.list_banners(db)
    assert len(cards) == len(library.DEFAULT_CARDS)
    assert len(banners) == len(library.DEFAULT_BANNERS)

    created = library.save_card(
        db,
        {
            "name": "Oferta Safra",
            "icon": "☕",
            "eyebrow": "SAFRA",
            "title": "Organize a colheita da {fazenda}",
            "body": "Controle **talhões** e lotes no celular.",
            "tone": "warm",
        },
        by_email="admin@sisfarm.com.br",
    )
    assert created.id is not None and created.tone == "warm"

    updated = library.save_card(
        db,
        {"name": "Oferta Safra 2", "icon": "🌱", "title": "Novo título", "body": "Descrição atualizada.", "tone": "dark"},
        by_email="admin@sisfarm.com.br",
        card=created,
    )
    assert updated.name == "Oferta Safra 2" and updated.tone == "dark"

    library.delete_card(db, created.id)
    assert db.get(MarketingCard, created.id) is None


def test_pieces_are_archived_not_deleted():
    from app.models.marketing import MarketingCtaPreset

    db = _session()
    card = library.list_cards(db)[0]
    banner = library.list_banners(db)[0]
    cta = library.list_cta_presets(db)[0]
    assert "arquivad" in library.archive_piece(db, "card", card.id)
    library.archive_piece(db, "banner", banner.id)
    library.archive_piece(db, "cta", cta.id)
    assert card.id not in [x.id for x in library.list_cards(db)]
    assert banner.id not in [x.id for x in library.list_banners(db)]
    assert cta.id not in [x.id for x in library.list_cta_presets(db)]
    assert db.get(MarketingCard, card.id).archived and db.get(MarketingCtaPreset, cta.id).archived
    assert card.id in [x.id for x in library.list_cards(db, include_archived=True)]
    # e-mails que já usam a peça continuam montando
    assert library.resolve_design(db, {"card_id": card.id}).get("card")


def test_banner_image_upload_resizes_and_duplicates():
    db = _session()
    banner = library.save_banner(
        db,
        {"name": "Foto Lavoura", "kind": "image", "theme": "photo"},
        by_email="admin@sisfarm.com.br",
        image_bytes=_sample_png(1600, 600),
        image_mime="image/png",
    )
    assert banner.image_token and banner.image_data
    with Image.open(io.BytesIO(banner.image_data)) as img:
        assert img.width == library.MAX_IMAGE_WIDTH

    found = library.banner_by_token(db, banner.image_token)
    assert found is not None and found.id == banner.id

    copy = library.duplicate_banner(db, banner.id, by_email="admin@sisfarm.com.br")
    assert copy.id != banner.id and copy.image_token != banner.image_token
    assert "(cópia)" in copy.name

    library.delete_banner(db, copy.id)
    assert db.get(MarketingBanner, copy.id) is None


def test_email_renderer_formats_rich_text_escapes_html_and_applies_mobile_rules():
    body = (
        "Oi, Renan! <script>alert(1)</script>\n\n"
        "## Resumo da safra\n"
        "- **Talhões** com ==custo real==\n"
        "- Esqueça ~~planilha~~ e __caderno__\n\n"
        "1. Passo *um*\n\n"
        "> [info] Dica importante\n\n"
        "---"
    )
    design = {
        "preheader": "Veja seus custos sem planilha.",
        "badge": "BOAS-VINDAS",
        "banner": {"kind": "text", "theme": "green", "eyebrow": "SAFRA", "title": "Tudo na palma da mão"},
        "card": {"icon": "🌱", "eyebrow": "BENEFÍCIO", "title": "Teste 14 dias", "body": "Sem **compromisso**.", "tone": "brand"},
        "mobile": {"banner": "hide", "font": "large", "cta": "full", "pad": "compact"},
    }
    html = email_renderer.render_marketing_email_html(
        subject="☕ Renan, conheça o SiSFarm",
        body=body,
        base_url="https://app.sisfarm.com.br",
        cta_label="Começar teste",
        cta_url="https://app.sisfarm.com.br/m/c/abc",
        unsubscribe_url="https://app.sisfarm.com.br/m/sair/abc",
        open_pixel_url="https://app.sisfarm.com.br/m/a/abc.gif",
        design=design,
    )
    assert "<script>" not in html and "&lt;script&gt;" in html
    assert "Veja seus custos sem planilha." in html
    assert "Tudo na palma da mão" in html
    assert "Teste 14 dias" in html
    assert "<strong" in html and "<mark" in html and "<u " in html and "<s " in html and "<em " in html
    assert ".mk-em-banner{display:none !important" in html
    assert ".mk-em-cta{display:block !important;width:100%" in html

    plain = email_renderer.render_plain_text(body, card=design["card"])
    assert "**" not in plain and "~~" not in plain and "==" not in plain
    assert "Teste 14 dias" in plain and "Sem compromisso." in plain


def test_campaign_and_flow_step_propagate_resolved_design():
    db = _session()
    library.ensure_defaults(db)
    card = library.list_cards(db)[0]
    banner = library.list_banners(db)[0]
    lead = MarketingLead(name="Renan Silva", email="renan@bela.com", farm_name="Fazenda Bela Vista",
                         city="Patrocínio", stage="lead")
    db.add(lead)
    db.flush()

    camp = campaigns.save(
        db,
        {
            "name": "Campanha Visual",
            "audience": "leads_testes",
            "channel": "email",
            "subject": "☕ {nome}, novidades da {fazenda}",
            "body": "Oi, {nome}! Confira os **novos recursos** da {fazenda} em {cidade}.",
            "cta_label": "Abrir agora",
            "cta_destination": "teste",
            "design": {
                "preheader": "Resumo para {fazenda}",
                "badge": "NOVIDADE",
                "banner_id": banner.id,
                "card_id": card.id,
                "mobile": {"banner": "compact", "font": "large", "cta": "full", "pad": "normal"},
            },
        },
        by_email="admin@sisfarm.com.br",
    )
    count = campaigns.schedule(db, camp, by_email="admin@sisfarm.com.br")
    assert count == 1
    msg = db.query(MarketingMessage).filter_by(campaign_id=camp.id).one()
    assert msg.design["preheader"] == "Resumo para Fazenda Bela Vista"
    assert msg.design["banner"]["id"] == banner.id
    assert msg.design["card"]["id"] == card.id
    rendered = messages.email_html(msg, "https://app.sisfarm.com.br")
    assert "Resumo para Fazenda Bela Vista" in rendered

    # Personalização de passo em régua pronta (Boas-vindas)
    flows.save_step_override(
        db,
        "boas_vindas",
        "0",
        {
            "subject": "🌱 {nome}, boas-vindas ao SiSFarm",
            "body": "Oi, {nome}! Veja **tudo** da {fazenda} em um lugar só.",
            "cta_label": "Começar agora",
            "cta_destination": "teste",
            "design": {"preheader": "Em 3 minutos", "banner_id": banner.id, "card_id": card.id},
        },
    )
    row = flows.ensure(db)["boas_vindas"]
    step = flows.find_step(flows.flow_for(row), "0")
    subj, body = flows.step_text(row, "0", step)
    assert subj == "🌱 {nome}, boas-vindas ao SiSFarm"
    assert "**tudo**" in body
    assert flows.step_design(row, "0")["banner_id"] == banner.id


def test_http_library_preview_banner_image_and_flow_step_customization(monkeypatch):
    from fastapi import FastAPI, Request
    from fastapi.staticfiles import StaticFiles
    from sqlalchemy.pool import StaticPool
    from starlette.middleware.sessions import SessionMiddleware

    from app.core.csrf import ensure_csrf_token
    from app.core.deps import get_current_user_web
    from app.db.session import get_db
    from app.models import User
    from app.web.marketing import router as marketing_router

    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, autoflush=False)
    admin_email = "dono@sisfarm.test"
    monkeypatch.setattr("app.web.marketing.is_super_admin_email", lambda e: e == admin_email)
    monkeypatch.setattr("app.services.marketing.customers.is_super_admin_email", lambda e: e == admin_email)

    with Session() as s:
        u = User(email=admin_email, name="Dono", hashed_password="x", is_active=True)
        s.add(u)
        s.commit()
        uid = u.id

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-secret")
    app.mount("/static", StaticFiles(directory="app/static"), name="static")
    app.include_router(marketing_router)

    def _get_db():
        with Session() as s:
            yield s

    def _get_user():
        with Session() as s:
            return s.get(User, uid)

    @app.get("/_csrf")
    def _csrf(request: Request):
        return {"token": ensure_csrf_token(request)}

    app.dependency_overrides[get_db] = _get_db
    app.dependency_overrides[get_current_user_web] = _get_user

    client = _LocalTestClient(app)

    # Páginas da Biblioteca, Campanhas e Réguas carregam sem erro
    page_lib = client.get("/marketing/biblioteca")
    assert page_lib.status_code == 200
    import re
    m = re.search(r'data-csrf="([^"]+)"', page_lib.text)
    assert m, "CSRF token ausente na página da biblioteca"
    headers = {"X-CSRF-Token": m.group(1)}
    assert client.get("/marketing/biblioteca?aba=banners").status_code == 200
    assert client.get("/marketing/biblioteca?aba=botoes").status_code == 200
    assert client.get("/marketing/campanhas").status_code == 200
    assert client.get("/marketing/campanhas/nova").status_code == 200
    assert client.get("/marketing/reguas").status_code == 200

    # Criar, atualizar e apagar texto de botão na Biblioteca
    r_cta = client.post("/marketing/biblioteca/botoes", headers=headers, json={
        "label": "Falar com a equipe", "destination": "inicio",
    })
    assert r_cta.status_code == 200 and r_cta.json()["ok"] is True
    cta_id = r_cta.json()["cta"]["id"]
    assert client.post(f"/marketing/biblioteca/botoes/{cta_id}", headers=headers, json={
        "label": "Falar no WhatsApp", "destination": "pezinho",
    }).json()["cta"]["label"] == "Falar no WhatsApp"
    assert client.post(f"/marketing/biblioteca/botoes/{cta_id}/apagar", headers=headers).json()["ok"] is True

    # Criar cartão via HTTP
    r_card = client.post("/marketing/biblioteca/cartoes", headers=headers, json={
        "name": "Cartão HTTP", "icon": "☕", "eyebrow": "NOVO", "title": "Título HTTP",
        "body": "Texto com **negrito**.", "tone": "brand",
    })
    assert r_card.status_code == 200 and r_card.json()["ok"] is True
    card_id = r_card.json()["card"]["id"]

    # Criar banner com upload de imagem via HTTP e baixar na rota pública /m/img/{token}
    r_ban = client.post(
        "/marketing/biblioteca/banners",
        headers=headers,
        data={"name": "Banner Foto HTTP", "kind": "image", "theme": "photo"},
        files={"image": ("foto.png", _sample_png(800, 300), "image/png")},
    )
    assert r_ban.status_code == 200 and r_ban.json()["ok"] is True
    banner_info = r_ban.json()["banner"]
    assert banner_info["image_token"]
    r_img = client.get(f"/m/img/{banner_info['image_token']}")
    assert r_img.status_code == 200 and r_img.headers["content-type"].startswith("image/")

    # Prévia ao vivo com modo celular
    r_pv = client.post("/marketing/previa-email", headers=headers, json={
        "subject": "☕ {nome}, teste visual",
        "body": "Oi, {nome}! Veja **destaque** e ==marca-texto==.",
        "cta_label": "Abrir",
        "design": {"preheader": "Snippet de teste", "banner_id": banner_info["id"], "card_id": card_id,
                   "mobile": {"banner": "hide", "font": "large", "cta": "full", "pad": "compact"}},
        "mobile_preview": True,
    })
    assert r_pv.status_code == 200 and r_pv.json()["ok"] is True
    assert "Snippet de teste" in r_pv.json()["html"]
    assert "Cartão HTTP" not in r_pv.json()["html"] and "Título HTTP" in r_pv.json()["html"]

    # Personalizar passo 0 da régua pronta boas_vindas e abrir prévia formatada
    r_step = client.post("/marketing/reguas/boas_vindas/passo/0", headers=headers, json={
        "subject": "🌱 {nome}, boas-vindas visuais",
        "body": "Oi, {nome}! Confira a **{fazenda}** no SiSFarm.",
        "cta_label": "Começar",
        "cta_destination": "teste",
        "design": {"preheader": "Em 3 minutos", "banner_id": banner_info["id"], "card_id": card_id},
    })
    assert r_step.status_code == 200 and r_step.json()["ok"] is True
    r_step_pv = client.get("/marketing/reguas/boas_vindas/passo/0/previa")
    assert r_step_pv.status_code == 200 and "Em 3 minutos" in r_step_pv.text

    # Salvar campanha como rascunho, listar em /marketing/campanhas, ver prévia e duplicar
    r_camp = client.post("/marketing/campanhas", headers=headers, json={
        "name": "Comunicado Colheita", "audience": "leads_testes", "channel": "email",
        "subject": "☕ {nome}, colheita organizada", "body": "Oi, {nome}! Veja **tudo** no SiSFarm.",
        "cta_label": "Abrir", "cta_destination": "teste",
        "design": {"preheader": "Resumo colheita", "banner_id": banner_info["id"], "card_id": card_id},
    })
    assert r_camp.status_code == 200 and r_camp.json()["ok"] is True
    camp_id = r_camp.json()["id"]
    list_html = client.get("/marketing/campanhas?situacao=rascunho").text
    assert "Comunicado Colheita" in list_html and "data-cp-config" in list_html and "marketing_campaigns.js" in list_html
    assert "Resumo colheita" in client.get(f"/marketing/campanhas/{camp_id}/previa").text
    r_dup = client.post(f"/marketing/campanhas/{camp_id}/duplicar", headers=headers)
    assert r_dup.status_code == 200 and r_dup.json()["ok"] is True and r_dup.json()["id"] != camp_id

    # Editor novo: rascunho de campanha e passo de régua abrem o editor em passos com a prévia de verdade
    ed_camp = client.get(f"/marketing/campanhas/nova?campanha={camp_id}")
    assert ed_camp.status_code == 200 and "data-mc-config" in ed_camp.text and "marketing_composer.js" in ed_camp.text
    ed_step = client.get("/marketing/reguas/boas_vindas/passo/0/escrever")
    assert ed_step.status_code == 200 and "data-mc-config" in ed_step.text and "/marketing/reguas/boas_vindas/passo/0" in ed_step.text
    assert client.get("/marketing/reguas/boas_vindas/passo/99/escrever", follow_redirects=False).status_code == 303
    assert "/passo/0/escrever" in client.get("/marketing/reguas?regua=boas_vindas").text


def test_checks_allow_coffee_market_price_but_block_plan_discounts():
    from app.services.marketing import checks

    assert checks.problems(
        "☕ {nome}, café subiu 10% ontem",
        "Oi, {nome}! O café está com um bom preço e subiu 10% só ontem. Acompanhe o custo por saca da {fazenda}.",
        "email",
        template=True,
    ) == []
    assert checks.problems(
        "Oferta",
        "Oi, {nome}! O preço do plano caiu com desconto especial hoje.",
        "email",
        template=True,
    )



def test_flow_emails_have_default_look_from_library():
    from app.services.marketing import checks, flows

    db = _session()
    library.list_cards(db)
    library.list_banners(db)
    card_keys = {x["key"] for x in library.DEFAULT_CARDS}
    banner_keys = {x["key"] for x in library.DEFAULT_BANNERS}
    for flow in flows.FLOWS:
        for _key, step in flows.iter_messages(flow):
            if step.channel != "email":
                continue
            assert step.look in flows.LOOKS, step.subject
            spec = flows.LOOKS[step.look]
            assert spec.get("card") in card_keys and (not spec.get("banner") or spec["banner"] in banner_keys)
            assert not checks.problems(step.subject, step.body, "email", template=True), step.subject
            design = flows.default_design(step.look, db)
            assert design.get("card_id") and design.get("preheader")
            # sem banco (ou peça apagada da Biblioteca) usa a versão de fábrica
            assert flows.default_design(step.look).get("card", {}).get("title")


def test_new_flow_pieces_enter_existing_library_once():
    from app.models.marketing import MarketingBanner, MarketingCard

    db = _session()
    # Biblioteca antiga: só as peças de antes
    for item in library.DEFAULT_CARDS:
        if item["key"] not in library.REGUAS_V2_CARDS:
            db.add(MarketingCard(**item))
    for item in library.DEFAULT_BANNERS:
        if item["key"] not in library.REGUAS_V2_BANNERS:
            db.add(MarketingBanner(**item))
    db.flush()
    assert len(library.list_cards(db)) == len(library.DEFAULT_CARDS)
    assert len(library.list_banners(db)) == len(library.DEFAULT_BANNERS)
    # apagar uma peça nova não a traz de volta
    florada = next(b for b in library.list_banners(db) if b.key == "florada")
    library.delete_banner(db, florada.id)
    assert not any(b.key == "florada" for b in library.list_banners(db))


def test_renderer_formats_headings_colors_links_and_strips_them_in_plain_text():
    from app.services.marketing import email_renderer as er

    html = er.render_rich_body_html("# Título\n\n-> ## Centro\n\n^ letra pequena\n\n"
                                    "[cor=azul]**Oi,**[/cor] [marca=amarelo]importante[/marca] [veja](https://sisfarm.com.br sem-sublinhado)")
    assert "Título" in html and "text-align:center" in html.replace(" ", "")
    assert 'color:#1F5FA8;font-weight:700' in html  # negrito pega a cor escolhida
    assert "#FFF0C7" in html and 'href="https://sisfarm.com.br"' in html and "text-decoration:none" in html.replace(" ", "")
    assert "<a" not in er.render_inline_html("[x](javascript:alert(1))")
    assert 'onmouseover="' not in er.render_inline_html('[x](https://a.b" onmouseover="x)')
    plain = er.render_plain_text("# Título\n\n[cor=verde]verde[/cor] e [link](https://a.b)")
    assert "[cor" not in plain and "# " not in plain and "verde" in plain


def test_templates_save_use_duplicate_archive_and_usage():
    import pytest

    db = _session()
    from app.models.marketing import MarketingCampaign
    from app.services.marketing import library
    from app.services.marketing import templates as tpl_svc

    library.ensure_defaults(db)
    banner = library.list_banners(db)[0]
    camp = MarketingCampaign(name="Feira do Café", channel="email", subject="Oi {nome}", body="Que bom te ver na Feira.",
                             cta_label="Quero ver", cta_destination="teste", design={"banner_id": banner.id}, status="rascunho")
    db.add(camp)
    db.flush()
    with pytest.raises(ValueError):
        tpl_svc.save_from_campaign(db, MarketingCampaign(name="Vazia", body=""), name="x", by_email=None)
    tpl = tpl_svc.save_from_campaign(db, camp, name="", by_email="dono@x")
    assert tpl.name == "Feira do Café" and tpl.design["banner_id"] == banner.id
    new = tpl_svc.start_campaign(db, tpl, by_email="dono@x")
    assert new.status == "rascunho" and new.body == camp.body and tpl.use_count == 1
    copy = tpl_svc.duplicate(db, tpl, by_email=None)
    tpl_svc.archive(db, copy)
    assert [t.id for t in tpl_svc.list_templates(db)] == [tpl.id]
    used = tpl_svc.usage(db)
    assert used[("cover", banner.id)]["count"] == 2 and used[("btn", "quero ver")]["count"] == 2


def test_campaign_panel_summarizes_status_and_funnel():
    from app.models.marketing import MarketingCampaign

    db = _session()
    db.add_all([MarketingCampaign(name="Rascunho A", channel="email", subject="", body="", status="rascunho"),
                MarketingCampaign(name="Agendada B", channel="whatsapp", subject="", body="Oi **{nome}**", status="agendada", recipients=3)])
    db.flush()
    data = campaigns.panel(db)
    assert data["counts"]["rascunho"] == 1 and data["counts"]["agendada"] == 1
    row = next(r for r in data["rows"] if r["name"] == "Agendada B")
    assert row["body"] == "Oi {nome}" and row["people"] == 3 and row["clicked"] is None


def test_ready_flows_copy_into_editable_definition():
    from app.services.marketing import custom
    from app.services.marketing.flows import FLOWS

    options = custom.ready_options()
    assert options and all(o["messages"] >= 1 for o in options)
    for flow in FLOWS:
        data = custom.clean(custom.definition_of(flow))  # toda régua pronta vira uma régua própria válida
        assert data["name"] == flow.name and data["steps"]
    trial = next(f for f in FLOWS if f.key == "teste_gratis")
    waits = [s["days"] for s in custom.definition_of(trial)["steps"] if s["type"] == "esperar"]
    assert waits and all(1 <= d <= 60 for d in waits)


def test_renderer_keeps_typed_text_literal_and_line_breaks():
    from app.services.marketing.email_renderer import render_inline_html, render_plain_text, render_rich_body_html

    assert render_inline_html(r"nota 5\* e 4\* hoje") == "nota 5* e 4* hoje"
    assert "<em" not in render_inline_html(r"\[novo] a\==b")
    html = render_rich_body_html("Oi\nmesma linha\n\n\\2024. Foi bom\n\n*a*​**b**")
    assert "Oi<br>mesma linha" in html
    assert "2024. Foi bom</p>" in html and "<table" not in html.split("2024")[0][-300:]
    assert "<em" in html and "</em>​<strong" in html
    assert render_plain_text(r"nota 5\* **b**") == "nota 5* b"
