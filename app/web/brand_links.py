"""Marca a ferro pelo telefone: QR Code e link para quem está no SiSGeo, e a página pública em que o cliente desenha."""

from __future__ import annotations

import logging

import segno
from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.models.user import User
from app.services import area_livestock, brand_links
from app.services.area_records import AreaRecordError
from app.web.digital_documents import _public_base_url
from app.web.routes import _area_analysis_denied, _area_livestock_reply, _area_scope, get_current_user_web, templates, validate_csrf

router = APIRouter()
logger = logging.getLogger(__name__)
PRIVATE = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff", "X-Robots-Tag": "noindex, nofollow", "Referrer-Policy": "no-referrer"}


def _refuse(message: str, status: int = 422) -> JSONResponse:
    return JSONResponse({"ok": False, "message": message}, status_code=status, headers=PRIVATE)


@router.post("/sisgeo/clientes/{client_id}/semoventes/marca/link")
def brand_link_open(request: Request, client_id: int, csrf_token: str = Form(...), db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    validate_csrf(request, csrf_token)
    if denied := _area_analysis_denied(user):
        return denied
    try:
        link = brand_links.open_link(db, _area_scope(user), client_id, user.email or "")
        db.commit()
    except AreaRecordError as exc:
        db.rollback()
        return _refuse(str(exc))
    url = _public_base_url(request) + brand_links.path(link)
    qr = segno.make(url, error="m").svg_inline(scale=5, border=2, dark="#16201A", light="#ffffff", omitsize=True)
    return JSONResponse({"ok": True, "url": url, "qr": qr, "until": link.expires_at.strftime("%d/%m/%Y")}, headers=PRIVATE)


@router.get("/sisgeo/clientes/{client_id}/semoventes/marca/recebida")
def brand_link_waiting(client_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    """A janela aberta pergunta de tempos em tempos se o desenho já chegou."""
    if denied := _area_analysis_denied(user):
        return denied
    scope = _area_scope(user)
    try:
        return JSONResponse({"ok": True, "received": brand_links.waiting(db, scope, area_livestock._client(db, scope, client_id))}, headers=PRIVATE)
    except AreaRecordError as exc:
        return _refuse(str(exc), 404)


@router.get("/sisgeo/clientes/{client_id}/semoventes/marca/recebida/{link_id}")
def brand_link_image(client_id: int, link_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    if denied := _area_analysis_denied(user):
        return denied
    try:
        return Response(brand_links.received_image(db, _area_scope(user), client_id, link_id), media_type="image/png", headers=PRIVATE)
    except AreaRecordError as exc:
        return _refuse(str(exc), 404)


@router.post("/sisgeo/clientes/{client_id}/semoventes/marca/recebida/{link_id}/descartar")
def brand_link_discard(request: Request, client_id: int, link_id: int, csrf_token: str = Form(...), db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    validate_csrf(request, csrf_token)
    if denied := _area_analysis_denied(user):
        return denied
    return _area_livestock_reply(db, user, client_id, lambda: brand_links.discard(db, _area_scope(user), client_id, link_id), "Desenho descartado.")


@router.get("/marca/{code}")
def brand_public_page(request: Request, code: str, db: Session = Depends(get_db)):
    link = brand_links.find(db, code)
    state = brand_links.state(link)
    return templates.TemplateResponse(request, "marca_desenhar.html", {
        "request": request, "state": state, "invite": brand_links.invitation(db, link) if state == "aberto" else {},
    }, status_code={"aberto": 200, "invalido": 404}.get(state, 410), headers=PRIVATE)


@router.post("/marca/{code}")
def brand_public_send(code: str, imagem: UploadFile = File(...), db: Session = Depends(get_db)):
    """Sem sessão nem CSRF: o próprio endereço é a autorização, e ele só permite mandar o desenho."""
    link = brand_links.find(db, code)
    if link is None:
        return _refuse("Este link não existe. Peça um novo a quem enviou.", 404)
    try:
        brand_links.receive(db, link, imagem.file.read(brand_links.MAX_BYTES + 1))
        db.commit()
    except AreaRecordError as exc:
        db.rollback()
        return _refuse(str(exc))
    except Exception:
        db.rollback()
        logger.exception("Falha ao receber o desenho da marca")
        return _refuse("Não consegui receber o desenho agora. Tente de novo em alguns minutos.", 500)
    return JSONResponse({"ok": True}, headers=PRIVATE)
