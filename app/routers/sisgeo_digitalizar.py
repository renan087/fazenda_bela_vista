"""SiSGeo · Digitalizar: o arquivo que veio do scanner (rascunho em scanner_scans) é guardado num documento da lista e,
só se a pessoa ligar a chave, leva para o cadastro do imóvel os campos que ela marcou.

O CCIR, a certidão do ITR e as certidões do cliente vão pelas rotas de envio de sempre (a página manda o PDF do
rascunho); aqui ficam os documentos da ficha do imóvel (matrícula, CAR, ART, SIGEF) e o "atualizar o cadastro"."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Body, Depends, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app.core.csrf import validate_csrf
from app.core.deps import get_current_user_web
from app.db.session import get_db
from app.models import User
from app.services import scanner_cadastro, scanner_scans

router = APIRouter(prefix="/sisgeo/digitalizados", tags=["sisgeo-digitalizar"])


def _web():
    from app.web import routes  # tarde, para não criar ciclo na importação

    return routes


def _error(message: str, status: int = 400) -> JSONResponse:
    return JSONResponse({"ok": False, "message": message}, status_code=status)


def _start(request: Request, body: dict[str, Any], db: Session, user: User, scan_id: str):
    validate_csrf(request, str(body.get("csrf_token") or request.headers.get("x-csrf-token") or ""))
    web = _web()
    denied = web._area_analysis_denied(user)
    if denied:
        return denied, None, None
    try:
        scan = scanner_scans.get_scan(db, scan_id, organization_id=user.organization_id, user_id=user.id)
    except LookupError:
        return _error("Este arquivo digitalizado não existe mais. Digitalize de novo.", 404), None, None
    prop = None
    if body.get("imovel_id"):
        from app.services.area_records import get_property

        prop = get_property(db, web._area_scope(user), body.get("imovel_id"))
        if prop is None:
            return _error("Imóvel não encontrado. Atualize a página e tente de novo.", 404), None, None
    return None, scan, prop


@router.post("/{scan_id}/cadastro")
def cadastro(scan_id: str, request: Request, body: dict[str, Any] = Body(...), db: Session = Depends(get_db),
             user: User = Depends(get_current_user_web)):
    """Sem `aplicar`: mostra o que o documento lido traz para o cadastro (ficha hoje → lido).
    Com `aplicar` (lista de campos, pode ser vazia): leva só esses e fecha o rascunho."""
    fail, scan, prop = _start(request, body, db, user, scan_id)
    if fail:
        return fail
    reading = scanner_scans.scan_preview(scan).get("reading") or {}
    if "aplicar" not in body:
        return {"ok": True, "campos": scanner_cadastro.changes(prop, reading) if prop is not None else []}
    if scan.status != "rascunho":
        return _error("Este arquivo já foi guardado.")
    keys = body.get("aplicar") if isinstance(body.get("aplicar"), list) else []
    count = scanner_cadastro.apply(prop, reading, keys) if prop is not None else 0
    scanner_scans.confirm_scan(db, scan, {"campos_atualizados": count, "imovel_id": prop.id if prop is not None else None})
    scan.pdf = None  # o arquivo já está no documento; o rascunho não precisa guardar outra cópia
    db.commit()
    return {"ok": True, "atualizados": count}


@router.post("/{scan_id}/guardar")
async def guardar(scan_id: str, request: Request, body: dict[str, Any] = Body(...), db: Session = Depends(get_db),
                  user: User = Depends(get_current_user_web)):
    """Guarda o PDF do rascunho num documento da ficha do imóvel (a versão anterior vai para o histórico).
    Não mexe no cadastro: isso só pela chave, em /cadastro."""
    fail, scan, prop = _start(request, body, db, user, scan_id)
    if fail:
        return fail
    if prop is None:
        return _error("Escolha o imóvel do documento.")
    from app.services import area_property_docs
    from app.services.area_records import AreaRecordError

    web = _web()
    try:
        kind = area_property_docs.check_kind(str(body.get("tipo") or ""))
        if kind in ("ccir", "cnd_itr"):
            raise AreaRecordError("O CCIR e a certidão do ITR vão pela janela do documento.")
        out = await run_in_threadpool(area_property_docs.save, db, web._area_scope(user), prop.id, kind, scan.pdf or b"",
                                      by=web._sisgeo_email(user), update_registry=False)
    except AreaRecordError as exc:
        return _error(str(exc), 422)
    return {"ok": True, "data": out}
