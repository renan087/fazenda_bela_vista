"""Marketing do SiSFarm (web): tela própria, só do super administrador, e as rotas públicas de rastreio.

Páginas: /marketing (painel), /marketing/leads, /marketing/campanhas, /marketing/reguas, /marketing/links,
/marketing/ia e /marketing/configuracoes.
Públicas: /l/<slug> (link rastreável), /m/a/<token>.gif (abertura), /m/c/<token> (clique), /m/sair/<token>.
As regras ficam em app/services/marketing.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.admin_access import is_super_admin_email
from app.core.csrf import ensure_csrf_token, validate_csrf
from app.core.deps import get_current_user_web
from app.db.session import get_db
from app.models import User
from app.models.marketing import (
    MarketingCampaign, MarketingEnrollment, MarketingLead, MarketingLink, MarketingMessage, MarketingSuggestion,
)
from app.services.marketing import (
    campaigns, checks, custom, customers, flows, links, messages, pilot, reports, runner, trial, writer,
)
from app.services.marketing import leads as lead_svc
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
        "public_base": _base_url(request),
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
            "flow_names": flows.names(db)}


@router.get("/marketing/leads", response_class=HTMLResponse)
def marketing_leads(request: Request, etapa: str = "", origem: str = "", q: str = "", pagina: int = 1,
                    lead: int | None = None, db: Session = Depends(get_db),
                    user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    page = max(1, min(pagina, 1000))
    rows, total = reports.lead_list(db, stage=etapa, source=origem, q=q, page=page)
    current = db.get(MarketingLead, lead) if lead else (rows[0] if rows else None)
    return _page(request, db, user, "marketing/leads.html", "leads", rows=rows, total=total, page=page,
                 pages=max(1, -(-total // 50)), stage=etapa if etapa in STAGES else "", source=origem, q=q,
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
    return _page(request, db, user, "marketing/reguas.html", "reguas", cards=cards, current=current,
                 levels=LEVELS, weekly_limit=runner.settings(db).weekly_limit, windows=SEND_WINDOWS,
                 step_text=flows.step_text, subject_b=flows.subject_b, suggestions=suggestions,
                 season_label=flows.season_label, writer_on=writer.available())


def _editor(request: Request, db: Session, user: User, row=None):
    return _page(request, db, user, "marketing/regua_editor.html", "reguas", row=row,
                 definition=custom.as_form(row), triggers=flows.TRIGGERS, conditions=flows.CONDITIONS,
                 dest_options=[[k, v[0]] for k, v in DESTINATIONS.items()], months=custom.MONTHS, stages=STAGES,
                 max_steps=custom.MAX_STEPS)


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

@router.get("/marketing/reguas/nova", response_class=HTMLResponse)
def marketing_flow_new(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    return _editor(request, db, user)


@router.get("/marketing/reguas/{key}/editar", response_class=HTMLResponse)
def marketing_flow_edit(key: str, request: Request, db: Session = Depends(get_db),
                        user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    row = flows.ensure(db).get(key)
    if row is None or not row.definition:
        return RedirectResponse("/marketing/reguas", status_code=303)
    if row.active:
        return RedirectResponse(f"/marketing/reguas?regua={key}", status_code=303)
    return _editor(request, db, user, row)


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
    held = db.scalars(select(MarketingMessage).where(MarketingMessage.status.in_(("segurada", "cancelada", "falhou")))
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
        html = messages.email_html(message, _base_url(request))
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
        return {"message": "Assunto trocado na régua." if decision == "aplicar" else "Sugestão descartada."}
    return await _action(request, db, user, run)


# ---------------- campanhas ----------------

def _campaign_context(db: Session, campaign: MarketingCampaign | None) -> dict:
    return {
        "campaign": campaign, "audiences": campaigns.AUDIENCES, "coffee_types": COFFEE_TYPES, "ufs": UFS,
        "destinations": DESTINATIONS, "recent": campaigns.results(db), "drafts": campaigns.drafts(db),
        "writer_on": writer.available(), "checklist": checks.checklist,
    }


@router.get("/marketing/campanhas", response_class=HTMLResponse)
def marketing_campaigns(request: Request, campanha: int | None = None, db: Session = Depends(get_db),
                        user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    campaign = db.get(MarketingCampaign, campanha) if campanha else None
    return _page(request, db, user, "marketing/campanhas.html", "campanhas", **_campaign_context(db, campaign))


def _audience_info(db: Session, data: dict) -> dict:
    values = campaigns.clean({**data, "name": data.get("name") or "Prévia"})
    config = runner.settings(db)
    group = campaigns.recipients(db, values["audience"], values["coffee_type"], values["state"], values["channel"],
                                 config.weekly_limit)
    sample = group.eligible[0] if group.eligible else None
    shown = campaigns.preview(values, sample)
    real = messages.email_ready(config) if values["channel"] == "email" else messages.whatsapp_ready(config)
    return {
        "count": len(group.eligible), "held": group.held, "unsubscribed": group.unsubscribed,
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


# ---------------- configurações de envio ----------------

def _services() -> dict:
    from app.core.config import get_settings
    from app.services import whatsapp

    s = get_settings()
    return {"smtp": bool(s.smtp_host and s.smtp_from_email), "smtp_from": s.smtp_from_email or "",
            "whatsapp": whatsapp.is_configured(), "whatsapp_number": s.whatsapp_display_number or "",
            "writer": writer.available(), "public_url": s.app_public_url}


@router.get("/marketing/configuracoes", response_class=HTMLResponse)
def marketing_settings(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if not is_super_admin_email(user.email):
        return _redirect_home()
    return _page(request, db, user, "marketing/configuracoes.html", "configuracoes", config=runner.settings(db),
                 services=_services(), windows=SEND_WINDOWS, max_limit=WEEKLY_LIMIT)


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
            raise ValueError("O e-mail do servidor (SMTP) não está configurado no Render. Configure antes de ligar.")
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
        return {"message": "Configurações salvas."}
    return await _action(request, db, user, run)


@router.post("/marketing/configuracoes/teste")
async def marketing_settings_test(request: Request, db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    def run(payload):
        from app.services.email_service import _send_email

        if not _services()["smtp"]:
            raise ValueError("O e-mail do servidor (SMTP) não está configurado no Render.")
        sample = MarketingMessage(subject="Teste do Marketing do SiSFarm", token="teste", cta_label="Abrir o SiSFarm",
                                  body="Oi! Este é um e-mail de teste do Marketing. Se chegou, o envio real funciona.",
                                  channel="email")
        try:
            _send_email(user.email, sample.subject, sample.body, "marketing-teste",
                        html_body=messages.email_html(sample, _base_url(request)),
                        reply_to=runner.settings(db).reply_to or None)
        except Exception:
            raise ValueError("O servidor de e-mail recusou o envio. Confira o SMTP nas variáveis do Render.") from None
        return {"message": f"E-mail de teste enviado para {user.email}."}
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


__all__ = ["router", "customers"]
