"""Marketing do SiSFarm (web): tela própria, só do super administrador, e as rotas públicas de rastreio.

Páginas: /marketing (painel), /marketing/leads, /marketing/reguas, /marketing/links, /marketing/ia.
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
from app.models.marketing import MarketingEnrollment, MarketingLead, MarketingLink, MarketingMessage
from app.services.marketing import customers, flows, links, messages, reports, runner
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import (
    CHANNELS, COFFEE_TYPES, DESTINATIONS, LEVELS, LINK_SOURCES, SEND_WINDOWS, SOURCES, STAGE_TONES, STAGES, UFS,
    WEEKLY_LIMIT, aware, first_name, initials, relative, when_label,
)
from app.web.routes import templates

router = APIRouter()
PRIVATE = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff", "X-Robots-Tag": "noindex"}
NAV = (
    ("painel", "Painel", "/marketing"),
    ("leads", "Leads", "/marketing/leads"),
    ("reguas", "Réguas automáticas", "/marketing/reguas"),
    ("links", "Links rastreáveis", "/marketing/links"),
    ("ia", "Relatório da IA", "/marketing/ia"),
)
SOON = ("Campanhas", "Configurações de envio")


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
        "mk_active": active, "mk_pending": messages.pending_count(db), "mk_paused": config.paused,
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
            "flow_names": {f.key: f.name for f in flows.FLOWS}}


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
    return _page(request, db, user, "marketing/reguas.html", "reguas", cards=cards, current=current,
                 levels=LEVELS, weekly_limit=WEEKLY_LIMIT, windows=SEND_WINDOWS)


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
    held = db.scalars(select(MarketingMessage).where(MarketingMessage.status.in_(("segurada", "cancelada")))
                      .order_by(MarketingMessage.created_at.desc()).limit(40)).all()
    return _page(request, db, user, "marketing/ia.html", "ia", tab=tab, pending=pending, held=held,
                 activity=reports.activity(db, limit=40), channels=reports.channel_results(db),
                 flow_names={f.key: f.name for f in flows.FLOWS},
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
        return {"message": f"Aprovada. Sai {when_label(aware(message.scheduled_for))} (envio simulado)."}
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
            parts += [f"{reguas['inscritos']} entrada(s) em réguas", f"{reguas['mensagens']} mensagem(ns) para aprovar"]
        if envios:
            parts.append(f"{envios['enviadas']} envio(s) simulado(s)")
        return {"message": "Rodada feita: " + ", ".join(parts) + "."}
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
