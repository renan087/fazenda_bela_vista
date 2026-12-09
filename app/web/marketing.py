"""Marketing do SiSFarm (web): tela própria, só do super administrador, e as rotas públicas de rastreio.

Páginas: /marketing (painel), /marketing/leads, /marketing/campanhas, /marketing/reguas, /marketing/links,
/marketing/ia e /marketing/configuracoes.
Públicas: /l/<slug> (link rastreável), /m/a/<token>.gif (abertura), /m/c/<token> (clique), /m/sair/<token>.
As regras ficam em app/services/marketing.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.admin_access import is_super_admin_email
from app.core.csrf import ensure_csrf_token, validate_csrf
from app.core.deps import get_current_user_web
from app.db.session import get_db
from app.models import User
from app.models.marketing import (
    MarketingBanner, MarketingCampaign, MarketingCard, MarketingCtaPreset, MarketingEnrollment, MarketingLead,
    MarketingLink, MarketingMessage, MarketingSuggestion, MarketingTemplate,
)
from app.services.marketing import (
    campaigns, checks, custom, customers, email_renderer, flows, library, links, messages, pilot, reports, runner,
    templates as tpl_svc, trial, writer,
)
from app.services.marketing import leads as lead_svc
from app.core.timezone import get_app_timezone
from app.services.marketing.common import (
    CHANNELS, COFFEE_TYPES, DESTINATIONS, LEVELS, LINK_SOURCES, SEND_WINDOWS, SOURCES, STAGE_TONES, STAGES, UFS,
    WEEKLY_LIMIT, aware, first_name, initials, next_window, now, relative, when_label,
)
from app.web.routes import templates

router = APIRouter()
PRIVATE = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff", "X-Robots-Tag": "noindex"}
NAV = (
    ("painel", "Painel", "/marketing"),
    ("leads", "Leads", "/marketing/leads"),
    ("campanhas", "Campanhas", "/marketing/campanhas"),
    ("reguas", "Réguas automáticas", "/marketing/reguas"),
    ("biblioteca", "Biblioteca", "/marketing/biblioteca"),
    ("links", "Links rastreáveis", "/marketing/links"),
    ("ia", "Relatório da IA", "/marketing/ia"),
    ("configuracoes", "Configurações de envio", "/marketing/configuracoes"),
)
SOON: tuple = ()


class NotAllowed(Exception):
    pass


def _guard(user: User) -> None:
    if not is_super_admin_email(user.email):
        raise NotAllowed


def _json(data, status=200):
    return JSONResponse(data, status_code=status, headers=PRIVATE)


def _base_url(request: Request) -> str:
    return str(request.base_url).rstrip("/")


def _page(request: Request, db: Session, user: User, template: str, active: str, **extra):
    config = runner.settings(db)
    context = {
        "request": request, "user": user, "csrf_token": ensure_csrf_token(request), "mk_nav": NAV, "mk_soon": SOON,
        "mk_active": active, "mk_pending": messages.pending_count(db) + len(pilot.pending(db)),
        "mk_paused": config.paused, "mk_config": config,
        "mk_last_run": relative(aware(config.last_run_at)) if config.last_run_at else "",
        "user_first_name": first_name(user.display_name or user.name or user.email),
        "STAGES": STAGES, "STAGE_TONES": STAGE_TONES, "SOURCES": SOURCES, "CHANNELS": CHANNELS,
        "initials": initials, "relative": relative, "aware": aware, "when_label": when_label,
        "public_base": _base_url(request), "now_": now(),
        "day_label": lambda d: aware(d).astimezone(get_app_timezone()).strftime("%d/%m"),
    }
    context.update(extra)
    db.commit()
    return templates.TemplateResponse(template, context, headers=PRIVATE)


async def _action(request: Request, db: Session, user: User, fn):
    """Confere quem é e o CSRF, roda a regra e devolve JSON com mensagem clara (nada fica gravado se der erro)."""
    try:
        _guard(user)
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        result = fn(payload or {})
        db.commit()
        return _json({"ok": True, **(result or {})})
    except NotAllowed:
        db.rollback()
        return _json({"ok": False, "error": "Só o super administrador usa o Marketing."}, 403)
    except ValueError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)
    except Exception:
        db.rollback()
        raise


def _redirect_home():
    return RedirectResponse("/dashboard", status_code=303)


# ---------------- páginas ----------------

@router.get("/marketing", response_class=HTMLResponse)
def marketing_home(request: Request, periodo: str = "30", db: Session = Depends(get_db),
                   user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    period = periodo if periodo in reports.PERIODS else "30"
    data = reports.dashboard(db, period)
    return _page(request, db, user, "marketing/painel.html", "painel", period=period, data=data,
                 pending=db.scalars(select(MarketingMessage).where(MarketingMessage.status == "pendente")
                                    .order_by(MarketingMessage.created_at.desc()).limit(3)).all())


def _lead_payload(payload: dict) -> lead_svc.LeadData:
    return lead_svc.LeadData(
        name=str(payload.get("name") or ""), email=payload.get("email"), phone=payload.get("phone"),
        farm_name=payload.get("farm_name"), city=payload.get("city"), state=payload.get("state"),
        coffee_type=payload.get("coffee_type"), area_ha=payload.get("area_ha"),
        source=str(payload.get("source") or "manual"), notes=payload.get("notes"))


def _ficha_context(db: Session, lead: MarketingLead) -> dict:
    events = list(lead.events[:12])
    enrollments = db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.lead_id == lead.id)
                             .order_by(MarketingEnrollment.started_at.desc())).all()
    return {"lead": lead, "events": events, "next": reports.next_step(db, lead), "enrollments": enrollments,
            "flow_names": flows.names(db), "all_tags": lead_svc.all_tags(db)}


@router.get("/marketing/leads", response_class=HTMLResponse)
def marketing_leads(request: Request, etapa: str = "", origem: str = "", q: str = "", pagina: int = 1,
                    lead: int | None = None, etiqueta: str = "", db: Session = Depends(get_db),
                    user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    page = max(1, min(pagina, 1000))
    tags = lead_svc.all_tags(db)
    tag = next((t for t in tags if t.casefold() == lead_svc.clean_tag(etiqueta).casefold()), "") if etiqueta else ""
    rows, total = reports.lead_list(db, stage=etapa, source=origem, q=q, tag=tag, page=page)
    current = db.get(MarketingLead, lead) if lead else (rows[0] if rows else None)
    return _page(request, db, user, "marketing/leads.html", "leads", rows=rows, total=total, page=page,
                 pages=max(1, -(-total // 50)), stage=etapa if etapa in STAGES else "", source=origem, q=q, tag=tag, tags=tags,
                 counts=reports.stage_counts(db), summary=reports.lead_summary(db),
                 coffee_types=COFFEE_TYPES, ufs=UFS, ficha=_ficha_context(db, current) if current else None)


@router.get("/marketing/leads/{lead_id}/ficha", response_class=HTMLResponse)
def marketing_lead_card(lead_id: int, request: Request, db: Session = Depends(get_db),
                        user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    lead = db.get(MarketingLead, lead_id)
    if lead is None:
        return Response("Lead não encontrado.", status_code=404)
    context = {"request": request, "csrf_token": ensure_csrf_token(request), "STAGES": STAGES,
               "STAGE_TONES": STAGE_TONES, "SOURCES": SOURCES, "initials": initials, "relative": relative,
               "aware": aware, **_ficha_context(db, lead)}
    return templates.TemplateResponse("marketing/_ficha.html", context, headers=PRIVATE)


@router.get("/marketing/reguas", response_class=HTMLResponse)
def marketing_flows(request: Request, regua: str = "", db: Session = Depends(get_db),
                    user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    cards = reports.flow_cards(db)
    current = next((c for c in cards if c["flow"].key == regua), cards[0])
    row = current["row"]
    suggestions = [x for x in pilot.pending(db) if x.flow_id == row.id]
    base = _base_url(request)
    lib_cards = [library.serialize_card(x) for x in library.list_cards(db)]
    lib_banners = [library.serialize_banner(x, base) for x in library.list_banners(db)]
    lib_ctas = [library.serialize_cta_preset(x) for x in library.list_cta_presets(db)]
    return _page(request, db, user, "marketing/reguas.html", "reguas", cards=cards, current=current,
                 levels=LEVELS, weekly_limit=runner.settings(db).weekly_limit, windows=SEND_WINDOWS,
                 step_text=flows.step_text, step_cta=flows.step_cta, branch_messages=flows.branch_messages,
                 step_design=lambda r, k, st=None: flows.step_design(r, k, st, db),
                 subject_b=flows.subject_b, suggestions=suggestions, season_label=flows.season_label,
                 writer_on=writer.available(), destinations=DESTINATIONS,
                 lib_cards=lib_cards, lib_banners=lib_banners, lib_ctas=lib_ctas,
                 ready_flows=custom.ready_options())


def _editor(request: Request, db: Session, user: User, row=None, definition: dict | None = None,
            catalog: bool = False):
    """Editor visual da régua: paleta e painel à esquerda, desenho da régua à direita; Configurações e Atividade."""
    from app.services.marketing.common import LEVELS, SEND_WINDOWS

    data = definition or custom.as_form(row)
    if row is None and definition is None:
        data = {**data, "steps": []}
    cfg = {
        "key": row.key if row else "", "active": bool(row.active) if row else False, "catalog": catalog,
        "since": row.approved_at.isoformat() if catalog and row is not None and row.active and row.approved_at else None,
        "origin": row.origin if row else "manual",
        "approved": bool(row and row.approved_at),
        "activity": flows.activity(db, row) if row is not None and row.id else None,
        "exits": flows.EXITS, "exitsSkip": flows.EXITS_SKIP, "goals": flows.GOALS, "goalByTrigger": flows.GOAL_BY_TRIGGER,
        "ufs": list(UFS), "filterCoffees": list(flows.FILTER_COFFEES), "destLabels": {k: v[0] for k, v in DESTINATIONS.items()},
        "level": row.level if row and row.level in LEVELS else "sugere", "definition": data,
        "triggers": {k: list(v) for k, v in flows.TRIGGERS.items()}, "conditions": flows.CONDITIONS,
        "until": flows.UNTIL, "splitBy": flows.SPLIT_BY, "untilOrder": list(flows.UNTIL), "maxTotal": custom.MAX_TOTAL, "maxDepth": custom.MAX_DEPTH,
        "dests": [[k, v[0]] for k, v in DESTINATIONS.items()], "months": list(custom.MONTHS),
        "stages": STAGES, "coffees": list(custom.coffee_options()), "max": custom.MAX_STEPS,
        "uses": {k: list(v) for k, v in flows.USES.items()}, "tags": lead_svc.all_tags(db),
        "flows": [[r.key, f.name, bool(r.active)] for f, r in flows.all_flows(db) if not row or r.key != row.key],
        "campaigns": [[c.id, c.name] for c in db.scalars(select(MarketingCampaign).where(MarketingCampaign.status == "enviada")
                                                          .order_by(MarketingCampaign.id.desc()).limit(30))],
        "links": [[k.id, k.campaign or k.slug, SOURCES.get(k.source, k.source)] for k in db.scalars(
            select(MarketingLink).where(MarketingLink.archived.is_(False)).order_by(MarketingLink.id.desc()).limit(30))],
        "sources": SOURCES,
        "levels": {k: list(v) for k, v in LEVELS.items()},
        "windows": [f"{a}h às {b}h" for a, b in SEND_WINDOWS], "weekly": runner.settings(db).weekly_limit,
        "models": [tpl_svc.serialize(t) for t in tpl_svc.list_templates(db)],
        "writerOn": writer.available(),
    }
    return _page(request, db, user, "marketing/regua_editor.html", "reguas", row=row, rb=cfg,
                 page_title=data.get("name") or "Nova régua")


@router.get("/marketing/leads/busca")
def marketing_lead_search(q: str = "", db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _json({"ok": False, "error": "Só o super administrador usa o Marketing."}, 403)
    rows = trial.search_leads(db, q)
    return _json({"ok": True, "leads": [
        {"id": lead.id, "name": lead.name, "detail": " · ".join(x for x in (
            STAGES.get(lead.stage, ""), lead.farm_name, f"{lead.city}-{lead.state}" if lead.city and lead.state else lead.city) if x)}
        for lead in rows]})


@router.get("/marketing/reguas/{key}/testar", response_class=HTMLResponse)
def marketing_flow_try(key: str, request: Request, lead: int = 0, db: Session = Depends(get_db),
                       user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    row = flows.ensure(db).get(key)
    person = db.get(MarketingLead, lead) if lead else None
    if row is None or person is None:
        return HTMLResponse("<p class='mk-form-error'>Régua ou pessoa não encontrada. Atualize a página.</p>",
                            status_code=404, headers=PRIVATE)
    result = trial.run(db, row, person, runner.settings(db).weekly_limit)
    db.rollback()  # o teste não grava nada
    return templates.TemplateResponse("marketing/_teste_regua.html", {"request": request, "t": result},
                                      headers=PRIVATE)

@router.post("/marketing/reguas/filtro/contar")
async def marketing_flow_filter_count(request: Request, db: Session = Depends(get_db),
                                      user: User = Depends(get_current_user_web)):
    """Quantos leads atendem hoje ao filtro do gatilho (para ver o tamanho antes de ligar). Não grava nada."""
    def run(payload):
        criteria = custom._filter_tuple(custom._filter(payload.get("filter")))
        leads = db.scalars(select(MarketingLead).where(MarketingLead.unsubscribed_at.is_(None))).all()
        return {"count": sum(1 for lead in leads if flows.filter_match(criteria, lead)),
                "label": flows.filter_label(criteria)}

    return await _action(request, db, user, run)


@router.post("/marketing/reguas/testar-rascunho")
async def marketing_flow_try_draft(request: Request, db: Session = Depends(get_db),
                                   user: User = Depends(get_current_user_web)):
    """Testar com 1 pessoa o que está no editor, mesmo sem salvar. Não grava nada."""
    from app.models.marketing import MarketingFlow
    from app.services.marketing.common import LEVELS

    def run(payload):
        person = db.get(MarketingLead, int(payload.get("lead") or 0))
        if person is None:
            raise ValueError("Escolha uma pessoa para testar.")
        saved = flows.ensure(db).get(str(payload.get("key") or "")) if payload.get("key") else None
        draft = MarketingFlow(key=saved.key if saved else "rascunho", active=False,
                              level=payload.get("level") if payload.get("level") in LEVELS else "sugere",
                              definition=custom.clean(payload.get("definition") or {}), origin="manual")
        if saved is not None:
            draft.id = saved.id
        result = trial.run(db, draft, person, runner.settings(db).weekly_limit)  # o rascunho não entra na sessão
        return {"entry": list(result["entry"]), "notes": result["notes"], "level": result["level"],
                "lead": {"name": person.name, "detail": " · ".join(x for x in (
                    STAGES.get(person.stage, ""), person.coffee_type,
                    f"{person.city}-{person.state}" if person.city and person.state else person.city) if x)},
                "steps": [{k: v for k, v in item.items() if k in (
                    "index", "key", "answer", "kind", "title", "channel", "when", "note", "skip", "warn", "step_key", "subject",
                    "branch")} for item in result["steps"]]}

    return await _action(request, db, user, run)


@router.get("/marketing/reguas/nova", response_class=HTMLResponse)
def marketing_flow_new(request: Request, de: str = "", nome: str = "", db: Session = Depends(get_db),
                       user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    flow = next((f for f in flows.FLOWS if f.key == de), None)
    definition = custom.definition_of(flow) if flow else None
    if definition is None and nome.strip():
        definition = {"name": " ".join(nome.split())[:80], "description": "", "trigger": "lead_novo", "steps": []}
    return _editor(request, db, user, definition=definition)


@router.get("/marketing/reguas/{key}/editar", response_class=HTMLResponse)
def marketing_flow_edit(key: str, request: Request, db: Session = Depends(get_db),
                        user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    row = flows.ensure(db).get(key)
    if row is not None and not row.definition:  # pronta do SiSFarm: abre só para ver, com "Fazer uma cópia"
        flow = next((f for f in flows.FLOWS if f.key == key), None)
        definition = custom.definition_of(flow) if flow is not None else None
        if definition is not None:
            return _editor(request, db, user, row, definition=definition, catalog=True)
    if row is None or not row.definition:
        return RedirectResponse("/marketing/reguas", status_code=303)
    return _editor(request, db, user, row)  # ligada: abre só para ver (Atividade); mudar pede desligar


@router.post("/marketing/reguas/{key}/grupo")
async def marketing_flow_split_choice(key: str, request: Request, db: Session = Depends(get_db),
                                      user: User = Depends(get_current_user_web)):
    """Escolher (ou desfazer) o vencedor de um "Dividir em grupos", mesmo com a régua ligada."""
    def run(payload):
        row = flows.ensure(db).get(key)
        if row is None or not row.definition:
            raise ValueError("Régua não encontrada. Atualize a página.")
        letter = payload.get("group") or None
        flows.set_split_choice(row, str(payload.get("step") or ""), letter)
        return {"message": f"Pronto: todo mundo novo vai pelo Grupo {letter.upper()}." if letter
                else "A régua volta a dividir as pessoas entre os grupos.", "chosen": letter}

    return await _action(request, db, user, run)


PERIODS = {"7": 7, "30": 30, "tudo": None}


@router.get("/marketing/reguas/{key}/atividade")
def marketing_flow_activity(key: str, dias: str = "tudo", db: Session = Depends(get_db),
                            user: User = Depends(get_current_user_web)):
    """Números da régua num período (7 dias, 30 dias ou desde a última edição), para a aba Atividade."""
    if not is_super_admin_email(user.email):
        return _json({"ok": False, "error": "Só o super administrador usa o Marketing."}, 403)
    row = flows.ensure(db).get(key)
    if row is None:
        return _json({"ok": False, "error": "Régua não encontrada. Atualize a página."}, 404)
    return _json({"ok": True, "activity": flows.activity(db, row, PERIODS.get(dias))})


@router.get("/marketing/reguas/{key}/atividade.csv")
def marketing_flow_activity_csv(key: str, dias: str = "tudo", db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    """Planilha do relatório por passo (abre no Excel: separada por ponto e vírgula, com acentos)."""
    import csv
    import io

    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    row = flows.ensure(db).get(key)
    if row is None:
        return Response("Régua não encontrada.", status_code=404)
    data = flows.activity(db, row, PERIODS.get(dias))
    names = {"email": "E-mail", "whatsapp": "WhatsApp", "equipe": "Avisar a equipe"}
    out = io.StringIO()
    out.write("\ufeff")
    w = csv.writer(out, delimiter=";")
    w.writerow(["Passo", "Canal", "Enviadas", "Abriram", "Clicaram", "Responderam", "Saíram", "Chegaram à meta",
                "Taxa de abertura", "Taxa de clique"])
    pct = lambda n, d: f"{round(100 * n / d)}%" if d else ""  # noqa: E731
    for item in data["report"]:
        sent = item["enviadas"]
        w.writerow([item["name"] + (" (desligado)" if item["off"] else ""), names.get(item["channel"], item["channel"]),
                    sent, item["abriram"], item["clicaram"], item["responderam"], item["sairam"],
                    item.get("meta", 0), pct(item["abriram"], sent) if item["channel"] == "email" else "", pct(item["clicaram"], sent)])
    t = data["totals"]
    w.writerow([])
    w.writerow(["Entraram", t["entraram"]]); w.writerow(["Na régua agora", t["agora"]])
    w.writerow(["Chegaram ao fim", t["fim"]]); w.writerow(["Saíram antes", t["sairam"]])
    if data.get("goal"):
        w.writerow(["Meta", data["goal_label"]]); w.writerow(["Chegaram à meta", t["meta"]])
        w.writerow(["Depois de sair da régua", t["meta_depois"]]); w.writerow(["Já tinham feito ao entrar", t["meta_ja"]])
    period = {"7": "7-dias", "30": "30-dias"}.get(dias, "desde-a-edicao")
    return Response(out.getvalue(), media_type="text/csv; charset=utf-8", headers={
        **PRIVATE, "Content-Disposition": f'attachment; filename="regua-{key}-{period}.csv"'})


@router.get("/marketing/links", response_class=HTMLResponse)
def marketing_links(request: Request, origem: str = "", db: Session = Depends(get_db),
                    user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    source = origem if origem in LINK_SOURCES else ""
    rows, stats = reports.links_table(db, source)
    return _page(request, db, user, "marketing/links.html", "links", rows=rows, stats=stats, source=source,
                 destinations=DESTINATIONS, link_sources=LINK_SOURCES)


@router.get("/marketing/ia", response_class=HTMLResponse)
def marketing_ai(request: Request, aba: str = "pendentes", db: Session = Depends(get_db),
                 user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    tab = aba if aba in ("pendentes", "feito", "seguradas") else "pendentes"
    pending = db.scalars(select(MarketingMessage).where(MarketingMessage.status == "pendente")
                         .order_by(MarketingMessage.created_at)).all()
    held = db.scalars(select(MarketingMessage).where(MarketingMessage.status.in_(("segurada", "cancelada", "falhou", "incerta")))
                      .order_by(MarketingMessage.created_at.desc()).limit(40)).all()
    return _page(request, db, user, "marketing/ia.html", "ia", tab=tab, pending=pending, held=held,
                 suggestions=pilot.pending(db), step_label=pilot.step_label,
                 activity=reports.activity(db, limit=40), channels=reports.channel_results(db),
                 flow_names=flows.names(db),
                 sent_today=_sent_today(db))


def _sent_today(db: Session) -> int:
    from sqlalchemy import func

    from app.services.marketing.common import now

    start = now().replace(hour=0, minute=0, second=0, microsecond=0)
    return db.scalar(select(func.count(MarketingMessage.id)).where(
        MarketingMessage.status == "enviada", MarketingMessage.sent_at >= start)) or 0


@router.get("/marketing/mensagens/{message_id}/previa", response_class=HTMLResponse)
def marketing_message_preview(message_id: int, request: Request, db: Session = Depends(get_db),
                              user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    message = db.get(MarketingMessage, message_id)
    if message is None:
        return Response("Mensagem não encontrada.", status_code=404)
    if message.channel == "email":
        html = messages.email_html(message, _base_url(request), db=db)
    else:
        text = messages.whatsapp_text(message, _base_url(request))
        from html import escape

        html = ("<!doctype html><meta charset='utf-8'><body style='margin:0;padding:16px;background:#E9E4DA;"
                "font:14px/1.5 Inter,system-ui,sans-serif'><div style='background:#fff;border-radius:10px;"
                f"padding:10px 12px;max-width:85%;white-space:pre-line'>{escape(text)}</div></body>")
    headers = {**PRIVATE, "Content-Security-Policy": "default-src 'none'; img-src * data:; style-src 'unsafe-inline'; font-src *"}
    return HTMLResponse(html, headers=headers)


# ---------------- ações (JSON) ----------------

def _lead_or_error(db: Session, lead_id: int) -> MarketingLead:
    lead = db.get(MarketingLead, lead_id)
    if lead is None:
        raise ValueError("Lead não encontrado. Atualize a página.")
    return lead


@router.post("/marketing/leads")
async def marketing_lead_create(request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        lead = lead_svc.create(db, _lead_payload(payload))
        return {"id": lead.id, "message": "Lead cadastrado."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads/{lead_id}")
async def marketing_lead_update(lead_id: int, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        lead_svc.update(db, _lead_or_error(db, lead_id), _lead_payload(payload))
        return {"id": lead_id, "message": "Dados salvos."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads/{lead_id}/etapa")
async def marketing_lead_stage(lead_id: int, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        lead = _lead_or_error(db, lead_id)
        stage = str(payload.get("stage") or "")
        lead_svc.set_stage(db, lead, stage, reason="Movido à mão pela equipe")
        return {"id": lead_id, "message": f"Lead em {STAGES[stage]}."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads/{lead_id}/etiquetas")
async def marketing_lead_tags(lead_id: int, request: Request, db: Session = Depends(get_db),
                              user: User = Depends(get_current_user_web)):
    def run(payload):
        lead = _lead_or_error(db, lead_id)
        tag = lead_svc.clean_tag(payload.get("tag"))
        if payload.get("remove"):
            lead_svc.remove_tag(db, lead, tag, detail="Tirada à mão pela equipe")
            return {"id": lead_id, "message": f"Etiqueta “{tag}” tirada."}
        if not lead_svc.add_tag(db, lead, tag, detail="Posta à mão pela equipe"):
            raise ValueError(f"{lead.name} já tem a etiqueta “{tag}”.")
        return {"id": lead_id, "message": f"Etiqueta “{tag}” colocada."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads/{lead_id}/pausa")
async def marketing_lead_pause(lead_id: int, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        lead = _lead_or_error(db, lead_id)
        lead_svc.set_paused(db, lead, bool(payload.get("paused")))
        return {"id": lead_id, "paused": lead.automations_paused,
                "message": "Automações pausadas." if lead.automations_paused else "Automações retomadas."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads/{lead_id}/apagar")
async def marketing_lead_delete(lead_id: int, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        lead = _lead_or_error(db, lead_id)
        if lead.organization_id:
            raise ValueError("Este lead é um cliente do SiSFarm. Os dados dele saem junto com a conta.")
        lead_svc.delete(db, lead)
        return {"message": "Lead e histórico apagados."}
    return await _action(request, db, user, run)


@router.post("/marketing/leads-em-lote")
async def marketing_leads_bulk(request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        ids = [int(i) for i in (payload.get("ids") or []) if str(i).isdigit()][:500]
        if not ids:
            raise ValueError("Selecione ao menos um lead.")
        action = payload.get("action")
        if action not in ("pausar", "retomar"):
            raise ValueError("Ação desconhecida.")
        for lead in db.scalars(select(MarketingLead).where(MarketingLead.id.in_(ids))):
            lead_svc.set_paused(db, lead, action == "pausar")
        verb = "pausadas" if action == "pausar" else "retomadas"
        return {"message": f"Automações {verb} para {len(ids)} pessoa{'s' if len(ids) != 1 else ''}."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/{key}/ligar")
async def marketing_flow_on(key: str, request: Request, db: Session = Depends(get_db),
                            user: User = Depends(get_current_user_web)):
    def run(payload):
        flows.set_active(db, key, True, by_email=user.email)
        return {"message": "Régua ligada. As mensagens dela vão aparecer no Relatório da IA para você aprovar."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/{key}/desligar")
async def marketing_flow_off(key: str, request: Request, db: Session = Depends(get_db),
                             user: User = Depends(get_current_user_web)):
    def run(payload):
        flows.set_active(db, key, False, by_email=user.email)
        return {"message": "Régua desligada. Quem estava nela saiu, e as mensagens pendentes foram canceladas."}
    return await _action(request, db, user, run)


@router.post("/marketing/links")
async def marketing_link_create(request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        link = links.create(db, destination=str(payload.get("destination") or ""),
                            source=str(payload.get("source") or ""), campaign=str(payload.get("campaign") or ""),
                            slug=str(payload.get("slug") or "") or None, created_by=user.email)
        return {"id": link.id, "slug": link.slug, "url": f"{_base_url(request)}/l/{link.slug}",
                "message": "Link criado."}
    return await _action(request, db, user, run)


@router.post("/marketing/links/{link_id}/arquivar")
async def marketing_link_archive(link_id: int, request: Request, db: Session = Depends(get_db),
                                 user: User = Depends(get_current_user_web)):
    def run(payload):
        link = db.get(MarketingLink, link_id)
        if link is None:
            raise ValueError("Link não encontrado.")
        link.archived = True
        return {"message": "Link arquivado. Quem clicar nele ainda chega ao destino."}
    return await _action(request, db, user, run)


@router.get("/marketing/links/{link_id}/qr.svg")
def marketing_link_qr(link_id: int, request: Request, baixar: int = 0, db: Session = Depends(get_db),
                      user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    link = db.get(MarketingLink, link_id)
    if link is None:
        return Response(status_code=404)
    headers = dict(PRIVATE)
    if baixar:
        headers["Content-Disposition"] = f'attachment; filename="qr-{link.slug}.svg"'
    return Response(links.qr_svg(f"{_base_url(request)}/l/{link.slug}"), media_type="image/svg+xml", headers=headers)


@router.post("/marketing/mensagens/{message_id}/aprovar")
async def marketing_message_approve(message_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        message = db.get(MarketingMessage, message_id)
        if message is None:
            raise ValueError("Mensagem não encontrada. Atualize a página.")
        messages.approve(db, message, by_email=user.email,
                         body=payload.get("body") if isinstance(payload.get("body"), str) else None,
                         subject=payload.get("subject") if isinstance(payload.get("subject"), str) else None)
        if message.channel == "equipe":
            return {"message": "Marcado como feito."}
        config = runner.settings(db)
        real = messages.email_ready(config) if message.channel == "email" else messages.whatsapp_ready(config)
        tail = "" if real else " (envio simulado)"
        return {"message": f"Aprovada. Sai {when_label(aware(message.scheduled_for))}{tail}."}
    return await _action(request, db, user, run)


@router.post("/marketing/mensagens/{message_id}/descartar")
async def marketing_message_discard(message_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        message = db.get(MarketingMessage, message_id)
        if message is None:
            raise ValueError("Mensagem não encontrada. Atualize a página.")
        messages.discard(db, message, by_email=user.email)
        return {"message": "Descartada. A régua segue para o próximo passo."}
    return await _action(request, db, user, run)


@router.post("/marketing/ia/pausa")
async def marketing_ai_pause(request: Request, db: Session = Depends(get_db),
                             user: User = Depends(get_current_user_web)):
    def run(payload):
        config = runner.settings(db)
        config.paused = bool(payload.get("paused"))
        return {"paused": config.paused,
                "message": "IA pausada: nada é preparado nem enviado." if config.paused else "IA ligada de novo."}
    return await _action(request, db, user, run)


@router.post("/marketing/rodar")
async def marketing_run_now(request: Request, db: Session = Depends(get_db),
                            user: User = Depends(get_current_user_web)):
    def run(payload):
        summary = runner.tick(db)
        reguas = summary.get("reguas") or {}
        envios = summary.get("envios") or {}
        clientes = summary["clientes"]
        parts = [f"{clientes['novos']} cliente(s) novo(s)", f"{clientes['mudaram']} mudança(s) de etapa"]
        if reguas:
            parts += [f"{reguas['inscritos']} entrada(s) em réguas", f"{reguas['mensagens']} mensagem(ns) preparada(s)"]
        if envios:
            parts.append(f"{envios['enviadas']} envio(s)")
            if envios.get("falharam"):
                parts.append(f"{envios['falharam']} falha(s) de envio")
        return {"message": "Rodada feita: " + ", ".join(parts) + "."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas")
async def marketing_flow_create(request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        row = custom.create(db, payload, by_email=user.email)
        return {"key": row.key, "message": "Régua criada. Confira os passos e ligue quando quiser."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/pedir-ia")
async def marketing_flow_ask_ai(request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        row = custom.propose(db, str(payload.get("request") or ""), by_email=user.email)
        return {"key": row.key, "message": "A IA montou uma régua. Confira os passos antes de aprovar."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/{key}/salvar")
async def marketing_flow_update(key: str, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        row = custom.update(db, flows.ensure(db).get(key), payload)
        return {"key": row.key, "message": "Régua salva."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/{key}/apagar")
async def marketing_flow_delete(key: str, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        row = flows.ensure(db).get(key)
        if row is not None and row.origin == "ia" and row.approved_at is None:
            custom.discard(db, row)
            return {"message": "Sugestão descartada."}
        custom.delete(db, row)
        return {"message": "Régua apagada."}
    return await _action(request, db, user, run)


@router.post("/marketing/reguas/{key}/nivel")
async def marketing_flow_level(key: str, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        row = flows.set_level(db, key, str(payload.get("level") or ""), by_email=user.email)
        text = {
            "sugere": "Nível Sugere: cada mensagem espera você aprovar.",
            "auto": "Nível Automática: as mensagens que passam na conferência saem sozinhas.",
            "piloto": "Nível Piloto: além de enviar, a IA testa assuntos e propõe mudanças para você aprovar.",
        }[row.level]
        return {"level": row.level, "message": text}
    return await _action(request, db, user, run)


@router.post("/marketing/sugestoes/{suggestion_id}/{decision}")
async def marketing_suggestion(suggestion_id: int, decision: str, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        suggestion = db.get(MarketingSuggestion, suggestion_id)
        if suggestion is None or decision not in ("aplicar", "descartar"):
            raise ValueError("Sugestão não encontrada. Atualize a página.")
        pilot.decide(db, suggestion, decision == "aplicar", by_email=user.email)
        if suggestion.field == "grupo":
            return {"message": f"Pronto: todo mundo novo vai pelo Grupo {suggestion.proposed}." if decision == "aplicar"
                    else "A régua continua dividindo as pessoas entre os grupos."}
        return {"message": "Assunto trocado na régua." if decision == "aplicar" else "Sugestão descartada."}
    return await _action(request, db, user, run)


# ---------------- editor de mensagem (campanhas e réguas) ----------------

def _sample_leads(db: Session, channel: str = "email", limit: int = 4) -> list[dict]:
    """Algumas pessoas de verdade para a prévia ("Como fulano vai ver")."""
    contact = MarketingLead.email if channel == "email" else MarketingLead.phone
    rows = db.scalars(select(MarketingLead).where(contact.is_not(None), contact != "")
                      .order_by(MarketingLead.id.desc()).limit(limit)).all()
    out = [{"id": lead.id, "label": lead.name + (f", {lead.city}" if lead.city else " (sem cidade)"),
            "nome": first_name(lead.name) or "você", "cidade": lead.city or "", "fazenda": lead.farm_name or ""}
           for lead in rows]
    return out or [{"id": None, "label": "Renan, Patrocínio", "nome": "Renan", "cidade": "Patrocínio",
                    "fazenda": "Fazenda Bela Vista"}]


def _composer_config(request: Request, db: Session, *, mode: str, channel: str, data: dict, **extra) -> dict:
    base = _base_url(request)
    return {
        "mode": mode, "channel": channel, "data": data, "writerOn": writer.available(),
        "smtpReady": _services()["smtp"],
        "lib": {
            "banners": [library.serialize_banner(x, base) for x in library.list_banners(db)],
            "cards": [library.serialize_card(x) for x in library.list_cards(db)],
            "ctas": [library.serialize_cta_preset(x) for x in library.list_cta_presets(db)],
        },
        "dests": [[k, v[0]] for k, v in DESTINATIONS.items()],
        "leads": _sample_leads(db, channel),
        **extra,
    }


@router.post("/marketing/escrever")
async def marketing_write(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(payload):
        channel = "whatsapp" if payload.get("channel") == "whatsapp" else "email"
        text = writer.campaign_text(str(payload.get("intent") or ""), channel,
                                    str(payload.get("para") or "Leads e testes")[:120])
        return {**text, "message": "A IA escreveu um rascunho. Confira cada passo e ajuste o que quiser."}
    return await _action(request, db, user, run)


@router.post("/marketing/escrever/ajustar")
async def marketing_write_adjust(request: Request, db: Session = Depends(get_db),
                                 user: User = Depends(get_current_user_web)):
    def run(payload):
        channel = "whatsapp" if payload.get("channel") == "whatsapp" else "email"
        body = writer.adjust_text(str(payload.get("body") or ""), channel, str(payload.get("how") or ""))
        return {"body": body, "message": "Pronto. Não gostou? Ctrl+Z desfaz."}
    return await _action(request, db, user, run)


@router.post("/marketing/escrever/assunto")
async def marketing_write_subject(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        subject = writer.subject_variant(str(payload.get("subject") or ""), str(payload.get("body") or ""))
        if not subject:
            raise ValueError("A IA não conseguiu sugerir outro assunto agora. Tente de novo.")
        return {"subject": subject, "message": "A IA sugeriu outro assunto."}
    return await _action(request, db, user, run)


@router.get("/marketing/reguas/{key}/passo/{step_key}/escrever", response_class=HTMLResponse)
def marketing_flow_step_write(key: str, step_key: str, request: Request, db: Session = Depends(get_db),
                              user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    row = flows.ensure(db).get(key)
    flow = flows.flow_for(row) if row else None
    step = flows.find_step(flow, step_key) if flow else None
    if step is None or step.channel not in ("email", "whatsapp"):
        return RedirectResponse(f"/marketing/reguas?regua={key}", status_code=303)
    subject, body = flows.step_text(row, step_key, step)
    cta_label, cta_dest = flows.step_cta(row, step_key, step)
    msgs = [k for k, m in flows.iter_messages(flow) if m.channel in ("email", "whatsapp")]
    back = f"/marketing/reguas?regua={key}"
    data = {"subject": subject or "", "body": body or "", "cta_label": cta_label or "",
            "cta_destination": cta_dest or "inicio", "design": flows.step_design(row, step_key, step, db)}
    cfg = _composer_config(
        request, db, mode="regua", channel=step.channel, data=data, channelLocked=True,
        urls={"save": f"/marketing/reguas/{key}/passo/{step_key}", "back": back},
        ctx={"title": flow.name, "pos": msgs.index(step_key) + 1 if step_key in msgs else 1, "total": len(msgs),
             "draftKey": f"mk-regua-{key}-{step_key}", "para": flow.name},
    )
    return _page(request, db, user, "marketing/escrever.html", "reguas", cfg=cfg, page_title=flow.name)


# ---------------- campanhas ----------------

def _campaign_context(db: Session, campaign: MarketingCampaign | None, base_url: str = "") -> dict:
    return {
        "campaign": campaign, "audiences": campaigns.AUDIENCES, "coffee_types": COFFEE_TYPES, "ufs": UFS,
        "destinations": DESTINATIONS, "recent": campaigns.results(db), "drafts": campaigns.drafts(db),
        "writer_on": writer.available(), "checklist": checks.checklist,
        "lib_cards": [library.serialize_card(x) for x in library.list_cards(db)],
        "lib_banners": [library.serialize_banner(x, base_url) for x in library.list_banners(db)],
        "lib_ctas": [library.serialize_cta_preset(x) for x in library.list_cta_presets(db)],
        "smtp_ready": _services()["smtp"],
    }


@router.get("/marketing/campanhas", response_class=HTMLResponse)
def marketing_campaigns(request: Request, campanha: int | None = None, situacao: str = "", canal: str = "",
                        q: str = "", ver: int | None = None, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    if campanha:
        return _campaign_page(request, db, user, db.get(MarketingCampaign, campanha))
    data = campaigns.panel(db)
    models = [{**tpl_svc.serialize(t), "body": campaigns._plain(t.body)[:400]} for t in tpl_svc.list_templates(db)]
    cfg = {**data, "status": situacao if situacao in ("rascunho", "agendada", "enviando", "enviada", "cancelada") else "all",
           "channel": canal if canal in CHANNELS else "all", "q": q, "sel": ver,
           "audiences": [[k, v[0]] for k, v in campaigns.AUDIENCES.items()], "models": models}
    return _page(request, db, user, "marketing/campanhas_lista.html", "campanhas", cp=cfg)


@router.get("/marketing/campanhas/nova", response_class=HTMLResponse)
def marketing_campaign_new(request: Request, campanha: int | None = None, capa: int | None = None,
                           quadro: int | None = None, botao: int | None = None, db: Session = Depends(get_db),
                           user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    start = {}  # "Usar numa campanha" da Biblioteca: a campanha nova já começa com a peça escolhida
    if capa and db.get(MarketingBanner, capa):
        start["banner_id"] = capa
    if quadro and db.get(MarketingCard, quadro):
        start["card_id"] = quadro
    preset = db.get(MarketingCtaPreset, botao) if botao else None
    return _campaign_page(request, db, user, db.get(MarketingCampaign, campanha) if campanha else None,
                          start_design=start, start_cta=preset)


def _campaign_page(request: Request, db: Session, user: User, campaign: MarketingCampaign | None,
                   start_design: dict | None = None, start_cta: MarketingCtaPreset | None = None):
    """Editor da campanha: a mensagem em passos (mesmo editor das réguas) e, no fim, conferir e enviar."""
    if campaign is not None and campaign.status != "rascunho":
        return _page(request, db, user, "marketing/campanha_editor.html", "campanhas", campaign=campaign)
    c = campaign
    channel = c.channel if c else "email"
    data = {
        "id": c.id if c else None, "name": c.name if c else "", "audience": c.audience if c else "leads_testes",
        "coffee_type": (c.coffee_type or "") if c else "", "state": (c.state or "") if c else "",
        "tag": (c.tag or "") if c else "",
        "intent": (c.intent or "") if c else "", "subject": (c.subject or "") if c else "",
        "body": (c.body or "") if c else "", "cta_label": (c.cta_label or "") if c else "Ver como funciona",
        "cta_destination": (c.cta_destination or "inicio") if c else "inicio",
        "design": dict(c.design or {}) if c else {},
    }
    if c is None:
        data["design"].update(start_design or {})
        if start_cta is not None:
            data["cta_label"], data["cta_destination"] = start_cta.label, start_cta.destination or "inicio"
    cfg = _composer_config(
        request, db, mode="campanha", channel=channel, data=data, channelLocked=False,
        urls={"save": "/marketing/campanhas", "back": "/marketing/campanhas", "audience": "/marketing/campanhas/publico",
              "test": "/marketing/campanhas/teste"},
        audiences=[[k, v[0]] for k, v in campaigns.AUDIENCES.items()], coffees=list(COFFEE_TYPES), ufs=list(UFS),
        tags=sorted({*lead_svc.all_tags(db), *([c.tag] if c and c.tag else [])}, key=str.casefold),
        ctx={"title": data["name"] or "Nova campanha", "draftKey": f"mk-camp-{data['id'] or 'nova'}",
             "para": campaigns.audience_label(data), "savedAt": relative(aware(c.updated_at)) if c else ""},
    )
    return _page(request, db, user, "marketing/escrever.html", "campanhas", cfg=cfg,
                 page_title=data["name"] or "Nova campanha")


@router.get("/marketing/campanhas/{campaign_id}/previa", response_class=HTMLResponse)
def marketing_campaign_preview_page(campaign_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    campaign = db.get(MarketingCampaign, campaign_id)
    if campaign is None or campaign.channel != "email":
        return Response("Campanha de e-mail não encontrada.", status_code=404)
    values = {"nome": "Renan", "cidade": "Patrocínio", "fazenda": "Fazenda Bela Vista"}
    base = _base_url(request)
    try:
        subject = (campaign.subject or campaign.name).format_map(values)
        body = (campaign.body or "").format_map(values)
    except (ValueError, IndexError, KeyError):
        subject, body = (campaign.subject or campaign.name), (campaign.body or "")
    resolved = library.resolve_design(db, campaign.design, values, base_url=base)
    html = email_renderer.render_marketing_email_html(
        subject=subject, body=body, base_url=base, cta_label=campaign.cta_label, cta_url="#",
        unsubscribe_url="#", design=resolved,
    )
    headers = {**PRIVATE, "Content-Security-Policy": "default-src 'none'; img-src * data:; style-src 'unsafe-inline'; font-src *"}
    return HTMLResponse(html, headers=headers)


@router.post("/marketing/campanhas/{campaign_id}/duplicar")
async def marketing_campaign_duplicate(campaign_id: int, request: Request, db: Session = Depends(get_db),
                                       user: User = Depends(get_current_user_web)):
    def run(payload):
        campaign = db.get(MarketingCampaign, campaign_id)
        if campaign is None:
            raise ValueError("Campanha não encontrada.")
        copy = campaigns.duplicate(db, campaign, by_email=user.email)
        return {"id": copy.id, "redirect": f"/marketing/campanhas/nova?campanha={copy.id}",
                "message": "Campanha duplicada como rascunho."}
    return await _action(request, db, user, run)


def _campaign_cost(channel: str, count: int) -> str:
    """Só o e-mail pelo Amazon SES tem custo por envio estimado aqui."""
    from app.services import email_delivery
    from app.services.marketing import email_controls

    if channel != "email" or email_delivery.provider_for("marketing") != "ses":
        return ""
    return email_controls.money(email_controls.cost_usd(count))


def _audience_info(db: Session, data: dict) -> dict:
    values = campaigns.clean({**data, "name": data.get("name") or "Prévia"})
    config = runner.settings(db)
    group = campaigns.recipients(db, values["audience"], values["coffee_type"], values["state"], values["channel"],
                                 config.weekly_limit, tag=values["tag"])
    sample = group.eligible[0] if group.eligible else None
    shown = campaigns.preview(values, sample)
    real = messages.email_ready(config) if values["channel"] == "email" else messages.whatsapp_ready(config)
    return {
        "count": len(group.eligible), "held": group.held, "unsubscribed": group.unsubscribed,
        "cost": _campaign_cost(values["channel"], len(group.eligible)),
        "no_contact": group.no_contact, "label": campaigns.audience_label(values),
        "sample": (f"{sample.name}{', ' + sample.city if sample.city else ''}{'-' + sample.state if sample.state else ''}"
                   if sample else "Pessoa de exemplo"),
        "subject": shown["subject"], "body": shown["body"], "real": real,
        "problems": checks.problems(values["subject"], values["body"], values["channel"], template=True),
        "checks": checks.checklist(values["channel"]), "when": when_label(next_window(now())),
        "template": config.whatsapp_template or "",
    }


@router.post("/marketing/campanhas/publico")
async def marketing_campaign_audience(request: Request, db: Session = Depends(get_db),
                                      user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda payload: _audience_info(db, payload))


@router.post("/marketing/campanhas/escrever")
async def marketing_campaign_write(request: Request, db: Session = Depends(get_db),
                                   user: User = Depends(get_current_user_web)):
    def run(payload):
        values = campaigns.clean({**payload, "name": payload.get("name") or "Campanha"})
        text = writer.campaign_text(str(payload.get("intent") or ""), values["channel"],
                                    campaigns.audience_label(values))
        return {**text, "message": "A IA escreveu uma versão. Confira e ajuste o que quiser."}
    return await _action(request, db, user, run)


@router.post("/marketing/campanhas")
async def marketing_campaign_save(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        campaign = None
        if payload.get("id"):
            campaign = db.get(MarketingCampaign, int(payload["id"]))
            if campaign is None:
                raise ValueError("Campanha não encontrada. Atualize a página.")
        campaign = campaigns.save(db, payload, by_email=user.email, campaign=campaign)
        if payload.get("confirm"):
            count = campaigns.schedule(db, campaign, by_email=user.email,
                                       weekly_limit=runner.settings(db).weekly_limit)
            return {"id": campaign.id, "status": campaign.status,
                    "message": f"Agendada para {count} pessoa{'s' if count != 1 else ''}, "
                               f"{when_label(aware(campaign.scheduled_for))}. Dá para cancelar até lá."}
        return {"id": campaign.id, "status": campaign.status, "message": "Rascunho salvo."}
    return await _action(request, db, user, run)


@router.post("/marketing/campanhas/{campaign_id}/cancelar")
async def marketing_campaign_cancel(campaign_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        campaign = db.get(MarketingCampaign, campaign_id)
        if campaign is None:
            raise ValueError("Campanha não encontrada.")
        count = campaigns.cancel(db, campaign)
        return {"message": f"Campanha cancelada. {count} mensagem(ns) não vão sair."}
    return await _action(request, db, user, run)


@router.post("/marketing/campanhas/{campaign_id}/apagar")
async def marketing_campaign_delete(campaign_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        campaign = db.get(MarketingCampaign, campaign_id)
        if campaign is None or campaign.status != "rascunho":
            raise ValueError("Só dá para apagar rascunhos.")
        db.delete(campaign)
        return {"message": "Rascunho apagado."}
    return await _action(request, db, user, run)


@router.post("/marketing/previa-email")
async def marketing_email_preview_render(request: Request, db: Session = Depends(get_db),
                                         user: User = Depends(get_current_user_web)):
    def run(payload):
        base = _base_url(request)
        lead = db.get(MarketingLead, int(payload["lead_id"])) if payload.get("lead_id") else None
        values = flows.personal_values(lead) if lead else {"nome": "Renan", "cidade": "Patrocínio", "fazenda": "Fazenda Bela Vista"}
        raw_subject = str(payload.get("subject") or "Assunto do e-mail")
        raw_body = str(payload.get("body") or "")
        try:
            subject = raw_subject.format_map(values)
        except (ValueError, IndexError, KeyError):
            subject = raw_subject
        try:
            body = raw_body.format_map(values)
        except (ValueError, IndexError, KeyError):
            body = raw_body
        design = library.normalize_design(payload.get("design") if isinstance(payload.get("design"), dict) else payload)
        resolved = library.resolve_design(db, design, values, base_url=base)
        cta_label = str(payload.get("cta_label") or "").strip() or None
        is_mobile = bool(payload.get("mobile_preview"))
        html = email_renderer.render_marketing_email_html(
            subject=subject, body=body, base_url=base, cta_label=cta_label, cta_url="#",
            unsubscribe_url="#", design=resolved, force_mobile=is_mobile, fluid_preview=not is_mobile,
        )
        # Na prévia o link não navega: dentro do quadro ele abriria uma página em branco ou bloqueada.
        html = html.replace("<head>", '<head><base target="_blank">', 1)
        return {"html": html, "subject": subject, "preheader": resolved.get("preheader") or ""}
    return await _action(request, db, user, run)


@router.post("/marketing/campanhas/teste")
async def marketing_campaign_send_test(request: Request, db: Session = Depends(get_db),
                                       user: User = Depends(get_current_user_web)):
    def run(payload):
        from app.services.email_service import _send_email
        from app.services.marketing.common import clean_email

        services = _services()
        if not services["smtp"]:
            raise ValueError(f"O envio de e-mail ({services['email_provider_label']}) não está configurado no Render.")
        to = clean_email(str(payload.get("to") or user.email))
        if not to:
            raise ValueError("Informe um e-mail válido para receber o teste.")
        values = {"nome": first_name(user.display_name or user.name) or "Renan", "cidade": "Patrocínio", "fazenda": "Fazenda Bela Vista"}
        raw_subject = str(payload.get("subject") or "").strip() or "Teste de campanha · SiSFarm"
        raw_body = str(payload.get("body") or "").strip() or "Prévia da campanha do Marketing do SiSFarm."
        try:
            subject = raw_subject.format_map(values)[:200]
            body = raw_body.format_map(values)
        except (ValueError, IndexError, KeyError):
            subject, body = raw_subject[:200], raw_body
        base = _base_url(request)
        design = library.normalize_design(payload.get("design") if isinstance(payload.get("design"), dict) else payload)
        resolved = library.resolve_design(db, design, values, base_url=base)
        cta_label = str(payload.get("cta_label") or "").strip() or None
        html = email_renderer.render_marketing_email_html(
            subject=subject, body=body, base_url=base, cta_label=cta_label,
            cta_url=f"{base}/cadastro", unsubscribe_url=f"{base}/", design=resolved,
        )
        plain = email_renderer.render_plain_text(body, card=resolved.get("card"))
        try:
            _send_email(to, f"[Teste] {subject}", plain, "marketing-teste", html_body=html,
                        reply_to=runner.settings(db).reply_to or None, category="marketing", db=db)
        except Exception:
            raise ValueError(f"O envio pelo {services['email_provider_label']} foi recusado. Confira as variáveis "
                             "do Render.") from None
        return {"message": f"E-mail de teste enviado para {to}."}
    return await _action(request, db, user, run)


@router.get("/marketing/reguas/{key}/passo/{step_key}/previa", response_class=HTMLResponse)
def marketing_flow_step_preview(key: str, step_key: str, request: Request, lead_id: int = 0,
                                db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return Response(status_code=403)
    row = flows.ensure(db).get(key)
    flow = flows.flow_for(row)
    step = flows.find_step(flow, step_key) if flow else None
    if row is None or step is None or step.channel != "email":
        return Response("Passo de e-mail não encontrado.", status_code=404)
    lead = db.get(MarketingLead, lead_id) if lead_id else None
    values = flows.personal_values(lead) if lead else {"nome": "Renan", "cidade": "Patrocínio", "fazenda": "Fazenda Bela Vista"}
    subject, body = flows.step_text(row, step_key, step)
    cta_label, _ = flows.step_cta(row, step_key, step)
    base = _base_url(request)
    resolved = library.resolve_design(db, flows.step_design(row, step_key, step, db), values, base_url=base)
    html = email_renderer.render_marketing_email_html(
        subject=subject.format_map(values), body=body.format_map(values), base_url=base,
        cta_label=cta_label, cta_url="#", unsubscribe_url="#", design=resolved,
    )
    headers = {**PRIVATE, "Content-Security-Policy": "default-src 'none'; img-src * data:; style-src 'unsafe-inline'; font-src *"}
    return HTMLResponse(html, headers=headers)


@router.post("/marketing/reguas/{key}/passo/{step_key}")
async def marketing_flow_step_save(key: str, step_key: str, request: Request, db: Session = Depends(get_db),
                                   user: User = Depends(get_current_user_web)):
    def run(payload):
        flows.save_step_override(db, key, step_key, payload)
        return {"message": "Visual e texto do passo salvos."}
    return await _action(request, db, user, run)


# ---------------- biblioteca: cartões de destaque e banners/imagens ----------------

@router.get("/marketing/biblioteca", response_class=HTMLResponse)
def marketing_library_page(request: Request, aba: str = "", db: Session = Depends(get_db),
                           user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    base = _base_url(request)
    cards = [library.serialize_card(x) for x in library.list_cards(db)]
    banners = [library.serialize_banner(x, base) for x in library.list_banners(db)]
    ctas = [library.serialize_cta_preset(x) for x in library.list_cta_presets(db)]
    models = [tpl_svc.serialize(x) for x in tpl_svc.list_templates(db)]
    used = tpl_svc.usage(db)

    def use(key):
        slot = used.get(key) or {}
        return {"used": slot.get("count", 0), "rate": slot.get("rate"), "uses": slot.get("uses", [])}

    items = (
        [{"k": "model", **m, "used": m["use_count"], "rate": None,
          "uses": [], "n": m["id"]} for m in models]
        + [{"k": "cover", **b, **use(("cover", b["id"])), "n": b["id"]} for b in banners]
        + [{"k": "card", **c, **use(("card", c["id"])), "n": c["id"]} for c in cards]
        + [{"k": "btn", **c, "name": c["label"], **use(("btn", c["label"].strip().lower())), "n": c["id"]} for c in ctas]
    )
    camps = [{"id": c.id, "name": c.name, "channel": c.channel, "subject": c.subject or "", "body": c.body or "",
              "status": campaigns.STATUS.get(c.status, c.status)}
             for c in db.scalars(select(MarketingCampaign).where(MarketingCampaign.body != "")
                                 .order_by(MarketingCampaign.updated_at.desc()).limit(40))]
    tab = {"cartoes": "card", "banners": "cover", "botoes": "btn", "modelos": "model"}.get(aba, "all")
    return _page(request, db, user, "marketing/biblioteca.html", "biblioteca", tab=tab,
                 cards=cards, banners=banners, ctas=ctas, destinations=DESTINATIONS,
                 lib_data={"items": items, "camps": camps, "tab": tab,
                           "dests": [[k, v[0] if isinstance(v, (tuple, list)) else v] for k, v in DESTINATIONS.items()]})


def _template_or_404(db: Session, tpl_id: int) -> MarketingTemplate:
    tpl = db.get(MarketingTemplate, tpl_id)
    if tpl is None or tpl.archived:
        raise ValueError("Esse modelo não existe mais. Atualize a página.")
    return tpl


@router.post("/marketing/modelos")
async def marketing_template_create(request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        campaign = db.get(MarketingCampaign, library._optional_int(payload.get("campaign_id")) or 0)
        if campaign is None:
            raise ValueError("Escolha a campanha que vira modelo.")
        tpl = tpl_svc.save_from_campaign(db, campaign, name=payload.get("name"), by_email=user.email)
        return {"model": tpl_svc.serialize(tpl), "message": f"“{tpl.name}” salvo como modelo na Biblioteca."}
    return await _action(request, db, user, run)


@router.post("/marketing/modelos/{tpl_id}")
async def marketing_template_rename(tpl_id: int, request: Request, db: Session = Depends(get_db),
                                    user: User = Depends(get_current_user_web)):
    def run(payload):
        tpl = tpl_svc.rename(db, _template_or_404(db, tpl_id), payload.get("name"))
        return {"model": tpl_svc.serialize(tpl), "message": "Modelo atualizado."}
    return await _action(request, db, user, run)


@router.post("/marketing/modelos/{tpl_id}/duplicar")
async def marketing_template_duplicate(tpl_id: int, request: Request, db: Session = Depends(get_db),
                                       user: User = Depends(get_current_user_web)):
    def run(payload):
        copy = tpl_svc.duplicate(db, _template_or_404(db, tpl_id), by_email=user.email)
        return {"model": tpl_svc.serialize(copy), "message": "Cópia criada. Edite o que quiser."}
    return await _action(request, db, user, run)


@router.post("/marketing/modelos/{tpl_id}/arquivar")
async def marketing_template_archive(tpl_id: int, request: Request, db: Session = Depends(get_db),
                                     user: User = Depends(get_current_user_web)):
    def run(payload):
        tpl_svc.archive(db, _template_or_404(db, tpl_id))
        return {"message": "Arquivado. Some das opções, mas campanhas já criadas não mudam."}
    return await _action(request, db, user, run)


@router.post("/marketing/modelos/{tpl_id}/usar")
async def marketing_template_use(tpl_id: int, request: Request, db: Session = Depends(get_db),
                                 user: User = Depends(get_current_user_web)):
    def run(payload):
        audience = payload.get("audience") if payload.get("audience") in campaigns.AUDIENCES else None
        campaign = tpl_svc.start_campaign(db, _template_or_404(db, tpl_id), by_email=user.email,
                                          name=payload.get("name"), audience=audience)
        return {"id": campaign.id, "href": f"/marketing/campanhas/nova?campanha={campaign.id}",
                "message": "Campanha criada a partir do modelo."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/cartoes")
async def marketing_card_create(request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        card = library.save_card(db, payload, by_email=user.email)
        return {"card": library.serialize_card(card), "message": "Cartão salvo na biblioteca."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/cartoes/{card_id}")
async def marketing_card_update(card_id: int, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        card = db.get(MarketingCard, card_id)
        if card is None:
            raise ValueError("Cartão não encontrado.")
        card = library.save_card(db, payload, by_email=user.email, card=card)
        return {"card": library.serialize_card(card), "message": "Cartão atualizado."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/{kind}/{piece_id}/arquivar")
async def marketing_piece_archive(kind: str, piece_id: int, request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    kinds = {"cartoes": "card", "banners": "banner", "botoes": "cta"}
    if kind not in kinds:
        raise HTTPException(status_code=404)

    def run(payload):
        return {"message": library.archive_piece(db, kinds[kind], piece_id)}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/cartoes/{card_id}/apagar")
async def marketing_card_delete(card_id: int, request: Request, db: Session = Depends(get_db),
                                user: User = Depends(get_current_user_web)):
    def run(payload):
        library.delete_card(db, card_id)
        return {"message": "Cartão removido da biblioteca."}
    return await _action(request, db, user, run)


async def _parse_banner_request(request: Request) -> tuple[dict, bytes | None, str | None]:
    ctype = (request.headers.get("content-type") or "").lower()
    if "multipart/form-data" in ctype:
        form = await request.form()
        data = {k: form.get(k) for k in ("name", "kind", "theme", "eyebrow", "title", "icon", "right_label", "right_value")}
        upload = form.get("image")
        image_bytes = image_mime = None
        if upload is not None and getattr(upload, "filename", None):
            image_bytes = await upload.read(library.MAX_IMAGE_BYTES + 1)
            image_mime = getattr(upload, "content_type", None)
        return data, image_bytes, image_mime
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    return (payload if isinstance(payload, dict) else {}), None, None


@router.post("/marketing/biblioteca/banners")
async def marketing_banner_create(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    try:
        _guard(user)
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        data, image_bytes, image_mime = await _parse_banner_request(request)
        banner = library.save_banner(db, data, by_email=user.email, image_bytes=image_bytes, image_mime=image_mime)
        db.commit()
        return _json({"ok": True, "banner": library.serialize_banner(banner, _base_url(request)),
                      "message": "Banner salvo na biblioteca."})
    except NotAllowed:
        db.rollback()
        return _json({"ok": False, "error": "Só o super administrador usa o Marketing."}, 403)
    except ValueError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)


@router.post("/marketing/biblioteca/banners/{banner_id}")
async def marketing_banner_update(banner_id: int, request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    try:
        _guard(user)
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        banner = db.get(MarketingBanner, banner_id)
        if banner is None:
            raise ValueError("Banner não encontrado.")
        data, image_bytes, image_mime = await _parse_banner_request(request)
        banner = library.save_banner(db, data, by_email=user.email, banner=banner,
                                     image_bytes=image_bytes, image_mime=image_mime)
        db.commit()
        return _json({"ok": True, "banner": library.serialize_banner(banner, _base_url(request)),
                      "message": "Banner atualizado."})
    except NotAllowed:
        db.rollback()
        return _json({"ok": False, "error": "Só o super administrador usa o Marketing."}, 403)
    except ValueError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)


@router.post("/marketing/biblioteca/banners/{banner_id}/duplicar")
async def marketing_banner_duplicate(banner_id: int, request: Request, db: Session = Depends(get_db),
                                     user: User = Depends(get_current_user_web)):
    def run(payload):
        copy = library.duplicate_banner(db, banner_id, by_email=user.email)
        return {"banner": library.serialize_banner(copy, _base_url(request)), "message": "Banner duplicado."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/banners/{banner_id}/apagar")
async def marketing_banner_delete(banner_id: int, request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        library.delete_banner(db, banner_id)
        return {"message": "Banner removido da biblioteca."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/botoes")
async def marketing_cta_create(request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        preset = library.save_cta_preset(db, payload, by_email=user.email)
        return {"cta": library.serialize_cta_preset(preset), "message": "Texto de botão salvo na biblioteca."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/botoes/{cta_id}")
async def marketing_cta_update(cta_id: int, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        preset = db.get(MarketingCtaPreset, cta_id)
        if preset is None:
            raise ValueError("Texto de botão não encontrado.")
        preset = library.save_cta_preset(db, payload, by_email=user.email, preset=preset)
        return {"cta": library.serialize_cta_preset(preset), "message": "Texto de botão atualizado."}
    return await _action(request, db, user, run)


@router.post("/marketing/biblioteca/botoes/{cta_id}/apagar")
async def marketing_cta_delete(cta_id: int, request: Request, db: Session = Depends(get_db),
                               user: User = Depends(get_current_user_web)):
    def run(payload):
        library.delete_cta_preset(db, cta_id)
        return {"message": "Texto de botão removido da biblioteca."}
    return await _action(request, db, user, run)


# ---------------- configurações de envio ----------------

def _services() -> dict:
    from app.core.config import get_settings
    from app.services import whatsapp

    from app.services import email_delivery

    s = get_settings()
    provider = email_delivery.provider_for("marketing")
    return {"smtp": email_delivery.ready("marketing"), "smtp_from": email_delivery.sender_email("marketing"),
            "email_provider": provider,
            "email_provider_label": "Amazon SES" if provider == "ses" else "Servidor SMTP (Brevo/Amelu)",
            "whatsapp": whatsapp.is_configured(), "whatsapp_number": s.whatsapp_display_number or "",
            "writer": writer.available(), "public_url": s.app_public_url}


def _email_volume(db: Session, config) -> dict:
    from app.services.marketing import email_controls as ec

    month, stats = ec.month_estimate(db), ec.health(db)
    today, month_sent, monthly = ec.sent_today(db), ec.sent_this_month(db), ec.monthly_cap(config)
    cap, level = ec.daily_cap(config), ec.warmup_cap(config)
    on_ses, has_data = ec._on_ses(), stats["sent"] > 0
    ring = 138.2  # 2·π·22, o anel dos números de hoje e do mês

    def bar(label, rate, places, scale_max, warn_at, err_at, hint, invert=False):
        if invert:  # entregues: quanto mais, melhor (escala de 90% a 100%, meta em 95%)
            pos = max(0.0, min(1.0, (rate - 0.90) / 0.10))
            tone = "ok" if rate >= warn_at else "warn"
        else:
            pos = max(0.0, min(1.0, rate / scale_max))
            tone = "err" if rate >= err_at else "warn" if rate >= warn_at else "ok"
        return {"label": label, "value": ec.pct(rate, places) if has_data else "—", "pos": round(pos * 100, 1),
                "tone": tone if has_data else "none", "hint": hint, "invert": invert}

    bars = [
        bar("Entregues", stats["delivery_rate"], 1, 1, ec.WARMUP_MIN_DELIVERY, 0, "meta: 95% ou mais para o teto subir",
            invert=True),
        bar("Devoluções", stats["bounce_rate"], 1, ec.BOUNCE_MAX_RATE * 1.5, ec.WARMUP_GOOD_BOUNCE,
            ec.BOUNCE_MAX_RATE, "sobe abaixo de 1% · pausa em 2%"),
        bar("Reclamações", stats["complaint_rate"], 2, ec.COMPLAINT_MAX_RATE * 1.5, ec.WARMUP_GOOD_COMPLAINT,
            ec.COMPLAINT_MAX_RATE, "sobe abaixo de 0,05% · pausa em 0,1%"),
    ]
    if config.email_suspended_reason:
        state, state_label = "err", "Envio pausado"
    elif has_data and any(b["tone"] in ("warn", "err") for b in bars):
        state, state_label = "warn", "Pede atenção"
    elif on_ses:
        state, state_label = "ok", "Envio saudável"
    else:
        state, state_label = "off", "Sem aumento gradual"

    initial = max(1, int(config.email_warmup_initial or ec.DEFAULT_WARMUP))
    daily = max(1, int(config.email_daily_limit or ec.DEFAULT_DAILY))
    ladder, step = [], initial
    while step < daily:
        ladder.append(step)
        step *= 2
    ladder.append(daily)
    if level and level not in ladder:
        ladder = sorted(set(ladder + [level]))
    if len(ladder) > 5:
        keep = {ladder[0], ladder[-1]}
        if level in ladder:
            i = ladder.index(level)
            keep |= set(ladder[max(0, i - 1):i + 2])
        ladder = sorted(keep)
    steps = [{"value": v, "state": "done" if level and v < level else "now" if v == level else "next",
              "last": v == daily} for v in ladder]
    note = config.email_warmup_note or ""
    trend = None
    if config.email_warmup_checked_on == ec.now().date() and note:
        trend = "up" if note.startswith("Subiu") else "down" if note.startswith("Reduzido") else None
    return {"today": today, "daily_cap": cap, "month": month_sent, "monthly_cap": monthly,
            "today_dash": round(ring * min(1.0, today / cap), 1) if cap else 0,
            "month_dash": round(ring * min(1.0, month_sent / monthly), 1) if monthly else 0,
            "warmup": level, "health": stats, "bars": bars, "has_data": has_data, "on_ses": on_ses,
            "state": state, "state_label": state_label, "steps": steps, "note": note, "trend": trend,
            "ses_month": month["sent"], "ses_cost": ec.money(month["cost"]),
            "ses_projected": month["projected"], "ses_projected_cost": ec.money(month["projected_cost"]),
            "price": ec.money(month["price"]).replace("< ", "") if month["price"] else "US$ 0,00",
            "pct": ec.pct}


@router.get("/marketing/configuracoes", response_class=HTMLResponse)
def marketing_settings(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    config = runner.settings(db)
    return _page(request, db, user, "marketing/configuracoes.html", "configuracoes", config=config,
                 services=_services(), windows=SEND_WINDOWS, max_limit=WEEKLY_LIMIT,
                 volume=_email_volume(db, config))


@router.post("/marketing/configuracoes")
async def marketing_settings_save(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        from app.services.marketing.common import clean_email

        services, config = _services(), runner.settings(db)
        email_mode = "real" if payload.get("email_mode") == "real" else "simulado"
        whatsapp_mode = "real" if payload.get("whatsapp_mode") == "real" else "simulado"
        template = " ".join(str(payload.get("whatsapp_template") or "").split())[:80] or None
        if email_mode == "real" and not services["smtp"]:
            raise ValueError(f"O envio de e-mail ({services['email_provider_label']}) não está configurado no "
                             "Render. Configure antes de ligar.")
        if whatsapp_mode == "real" and not services["whatsapp"]:
            raise ValueError("O WhatsApp da Meta não está configurado no Render. Configure antes de ligar.")
        if whatsapp_mode == "real" and not template:
            raise ValueError("Informe o nome do modelo de mensagem aprovado na Meta.")
        reply = str(payload.get("reply_to") or "").strip()
        reply_to = clean_email(reply) if reply else None
        if reply and not reply_to:
            raise ValueError("Confira o e-mail de resposta.")
        try:
            limit = int(payload.get("weekly_limit") or WEEKLY_LIMIT)
        except (TypeError, ValueError):
            limit = WEEKLY_LIMIT
        config.email_mode, config.whatsapp_mode, config.whatsapp_template = email_mode, whatsapp_mode, template
        config.reply_to, config.weekly_limit = reply_to, max(1, min(WEEKLY_LIMIT, limit))
        daily = _whole(payload.get("email_daily_limit"), config.email_daily_limit, 1, 50_000, "limite do dia")
        monthly = _whole(payload.get("email_monthly_limit"), config.email_monthly_limit, 1, 1_000_000,
                         "limite do mês")
        warm = _whole(payload.get("email_warmup_initial"), config.email_warmup_initial, 10, 50_000,
                      "começo do aumento gradual")
        if monthly < daily:
            raise ValueError("O limite do mês não pode ser menor que o do dia.")
        config.email_daily_limit, config.email_monthly_limit, config.email_warmup_initial = daily, monthly, warm
        return {"message": "Configurações salvas."}
    return await _action(request, db, user, run)


def _whole(value, current, low: int, high: int, label: str) -> int:
    if value in (None, ""):
        return int(current)
    try:
        number = int(str(value).replace(".", "").strip())
    except ValueError:
        raise ValueError(f"Confira o {label}: use só números.") from None
    if not low <= number <= high:
        raise ValueError(f"O {label} precisa ficar entre {low:,} e {high:,}.".replace(",", "."))
    return number


@router.post("/marketing/configuracoes/retomar-email")
async def marketing_settings_resume_email(request: Request, db: Session = Depends(get_db),
                                          user: User = Depends(get_current_user_web)):
    def run(payload):
        from app.services.marketing import email_controls

        email_controls.resume(runner.settings(db))
        return {"message": "Envio de e-mail do Marketing retomado. As mensagens seguradas saem no próximo horário."}
    return await _action(request, db, user, run)


@router.post("/marketing/configuracoes/teste")
async def marketing_settings_test(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        from app.services.email_service import _send_email

        services = _services()
        if not services["smtp"]:
            raise ValueError(f"O envio de e-mail ({services['email_provider_label']}) não está configurado no Render.")
        sample = MarketingMessage(subject="Teste do Marketing do SiSFarm", token="teste", cta_label="Abrir o SiSFarm",
                                  body="Oi! Este é um e-mail de teste do Marketing. Se chegou, o envio real funciona.",
                                  channel="email")
        try:
            _send_email(user.email, sample.subject, sample.body, "marketing-teste",
                        html_body=messages.email_html(sample, _base_url(request)),
                        reply_to=runner.settings(db).reply_to or None, category="marketing",
                        headers=messages.unsubscribe_headers(_base_url(request), "teste"), db=db)
        except Exception:
            raise ValueError(f"O envio pelo {services['email_provider_label']} foi recusado. Confira as variáveis "
                             "do Render.") from None
        return {"message": f"E-mail de teste enviado para {user.email} pelo {services['email_provider_label']}."}
    return await _action(request, db, user, run)


# ---------------- públicas: rastreio ----------------

@router.get("/l/{slug}")
def public_link(slug: str, request: Request, db: Session = Depends(get_db)):
    link = db.scalar(select(MarketingLink).where(MarketingLink.slug == slug[:60]))
    if link is None:
        return RedirectResponse("/", status_code=302)
    links.register_click(db, link)
    db.commit()
    response = RedirectResponse(links.target_url(link), status_code=302)
    response.set_cookie(links.COOKIE, link.slug, max_age=links.COOKIE_DAYS * 86400, httponly=True, samesite="lax",
                        secure=request.url.scheme == "https")
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/m/img/{token}")
def public_banner_image(token: str, db: Session = Depends(get_db)):
    banner = library.banner_by_token(db, token)
    if banner is None or not banner.image_data:
        return Response(status_code=404)
    return Response(
        banner.image_data,
        media_type=banner.image_mime or "image/jpeg",
        headers={"Cache-Control": "public, max-age=86400", "X-Content-Type-Options": "nosniff"},
    )


@router.get("/m/a/{token}.gif")
def public_open_pixel(token: str, db: Session = Depends(get_db)):
    message = messages.by_token(db, token)
    if message is not None:
        messages.mark_open(db, message)
        db.commit()
    return Response(messages.PIXEL, media_type="image/gif", headers={"Cache-Control": "no-store, max-age=0"})


@router.get("/m/c/{token}")
def public_click(token: str, request: Request, db: Session = Depends(get_db)):
    message = messages.by_token(db, token)
    if message is None:
        return RedirectResponse("/", status_code=302)
    target = messages.mark_click(db, message)
    db.commit()
    response = RedirectResponse(target, status_code=302)
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/m/sair/{token}", response_class=HTMLResponse)
def public_unsubscribe_page(token: str, request: Request, db: Session = Depends(get_db)):
    message = messages.by_token(db, token)
    done = bool(message and message.lead.unsubscribed_at)
    return templates.TemplateResponse("marketing/sair.html", {
        "request": request, "token": token if message else "", "done": done, "found": message is not None,
        "csrf_token": ensure_csrf_token(request)}, headers=PRIVATE)


@router.post("/m/sair/{token}", response_class=HTMLResponse)
async def public_unsubscribe(token: str, request: Request, db: Session = Depends(get_db)):
    form = await request.form()
    validate_csrf(request, form.get("csrf_token"))
    message = messages.by_token(db, token)
    if message is not None:
        messages.unsubscribe(db, message.lead)
        db.commit()
    return templates.TemplateResponse("marketing/sair.html", {
        "request": request, "token": "", "done": message is not None, "found": message is not None,
        "csrf_token": ensure_csrf_token(request)}, headers=PRIVATE)


@router.get("/m/sair/{token}/um-clique", response_class=HTMLResponse)
def public_unsubscribe_one_click_page(token: str, request: Request, db: Session = Depends(get_db)):
    """Aberto no navegador (GET) só mostra a confirmação: robôs que visitam links não tiram ninguém da lista."""
    return public_unsubscribe_page(token, request, db)


@router.post("/m/sair/{token}/um-clique")
async def public_unsubscribe_one_click(token: str, db: Session = Depends(get_db)):
    """Descadastro com um clique (RFC 8058, List-Unsubscribe-Post): o próprio Gmail/Yahoo faz este POST.

    Sem CSRF de propósito — quem chama é o provedor de e-mail, não o navegador; o token da mensagem é a prova.
    """
    message = messages.by_token(db, token)
    if message is not None:
        messages.unsubscribe(db, message.lead)
        db.commit()
    return Response(status_code=200, content="ok", media_type="text/plain", headers=PRIVATE)


__all__ = ["router", "customers"]
