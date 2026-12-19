"""Rotas do scanner (SiSFarm e SiSGeo). A página fala com o agente local, recebe as páginas e manda para cá com a sessão
de quem está logado; o agente nunca recebe senha nem chave do SiSFarm."""
from __future__ import annotations

import json
import re
import unicodedata
from typing import Any

from fastapi import APIRouter, Body, Depends, File, Form, HTTPException, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, RedirectResponse, Response
from sqlalchemy.orm import Session

from app.core.csrf import validate_csrf
from app.core.deps import get_current_user_web
from app.db.session import get_db
from app.models import User
from app.services import scanner_catalog, scanner_scans
from app.services.scanner_scans import Page, ScanError

router = APIRouter(prefix="/api/scanner", tags=["scanner"])

# Instaladores do SiSFarm Scanner: montados pelo GitHub (.github/workflows/scanner-agent.yml) a cada etiqueta scanner-v*.
RELEASES = "https://github.com/renan087/fazenda_bela_vista/releases/download"
INSTALLERS = {
    "windows": ("Windows 10 ou 11", "SiSFarm-Scanner-Windows.exe"),
    "mac_apple": ("Mac com chip Apple (M1 ou mais novo)", "SiSFarm-Scanner-Mac-Apple.dmg"),
    "mac_intel": ("Mac com processador Intel", "SiSFarm-Scanner-Mac-Intel.dmg"),
}


def agent_info(base_url: str = "https://sisfarm.com.br") -> dict[str, Any]:
    from scanner_agent import VERSION

    tag = f"scanner-v{VERSION}"
    return {
        "version": VERSION,
        "downloads": {key: f"{base_url}/api/scanner/agente/baixar/{key}" for key in INSTALLERS},
        "labels": {key: label for key, (label, _) in INSTALLERS.items()},
        "files": {key: f"{RELEASES}/{tag}/{name}" for key, (_, name) in INSTALLERS.items()},
    }


def _error(message: str, status: int = 400) -> JSONResponse:
    return JSONResponse({"ok": False, "message": message}, status_code=status)


def _csrf(request: Request, token: str | None = None) -> None:
    validate_csrf(request, token or request.headers.get("x-csrf-token") or "")


def _scan(db: Session, scan_id: str, user: User):
    try:
        return scanner_scans.get_scan(db, scan_id, organization_id=user.organization_id, user_id=user.id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/agente")
def agent():
    """Versão atual do SiSFarm Scanner e onde baixar (aberto: o programa consulta sem login). Links sempre em https."""
    return {"ok": True, **agent_info()}


@router.get("/agente/baixar/{sistema}")
def download(sistema: str):
    if sistema not in INSTALLERS:
        raise HTTPException(status_code=404, detail="Sistema não encontrado.")
    return RedirectResponse(agent_info()["files"][sistema], status_code=302)


@router.get("/drivers/{model_id}")
def driver(model_id: str, sistema: str = "windows", user: User = Depends(get_current_user_web)):
    """Onde baixar o driver: só o site oficial do fabricante (não guardamos driver), se ele está no ar e como achar."""
    from app.services.scanner_drivers import driver_help

    data = driver_help(model_id, sistema)
    if data is None:
        raise HTTPException(status_code=404, detail="Modelo de scanner não encontrado.")
    return {"ok": True, **data}


@router.get("/catalogo")
def catalog(sistema: str = "windows", q: str = "", user: User = Depends(get_current_user_web)):
    try:
        return {"ok": True, **scanner_catalog.catalog(sistema, q)}
    except scanner_catalog.ScannerCatalogError as exc:
        return _error(str(exc))


@router.get("/modelos/{model_id}")
def model(model_id: str, sistema: str = "windows", user: User = Depends(get_current_user_web)):
    found = scanner_catalog.find_model(model_id)
    if not found:
        return _error("Modelo não está no catálogo.", 404)
    try:
        return {"ok": True, "model": scanner_catalog.model_info(*found, sistema)}
    except scanner_catalog.ScannerCatalogError as exc:
        return _error(str(exc))


@router.post("/identificar")
def identify(request: Request, body: dict[str, Any] = Body(...), user: User = Depends(get_current_user_web)):
    """Recebe o que o agente achou na máquina e devolve cada aparelho reconhecido, ou pede para escolher da lista."""
    _csrf(request, body.get("csrf_token"))
    try:
        return {"ok": True, **scanner_catalog.identify(body.get("devices") or [], body.get("system"))}
    except scanner_catalog.ScannerCatalogError as exc:
        return _error(str(exc))


async def _read_pages(files: list[UploadFile]) -> list[Page]:
    if len(files) > scanner_scans.MAX_PAGES:
        raise ScanError(f"São {len(files)} páginas; o limite é {scanner_scans.MAX_PAGES} por vez. Divida o documento.")
    pages, total = [], 0
    for upload in files:
        data = await upload.read(scanner_scans.MAX_PAGE_BYTES + 1)
        total += len(data)
        if len(data) > scanner_scans.MAX_PAGE_BYTES or total > scanner_scans.MAX_TOTAL_BYTES:
            raise ScanError("O documento ficou grande demais. Escaneie com 300 DPI, em cinza ou preto e branco.")
        pages.append(Page(data=data, content_type=upload.content_type or "", filename=upload.filename or ""))
    return pages


def _plan(plano: str) -> list[dict] | None:
    if not plano.strip():
        return None
    try:
        plan = json.loads(plano)
    except ValueError as exc:
        raise ScanError("A ordem das páginas chegou com erro. Tente de novo.") from exc
    if not isinstance(plan, list) or not plan or not all(isinstance(x, dict) for x in plan):
        raise ScanError("A ordem das páginas chegou com erro. Tente de novo.")
    return plan


@router.post("/pdf/montar")
async def build_pdf(request: Request, paginas: list[UploadFile] = File(...), csrf_token: str = Form(""), plano: str = Form(""),
                    cor: str = Form(""), qualidade: int = Form(0), dpi: int = Form(300), nome: str = Form(""), compressao: str = Form("normal"),
                    user: User = Depends(get_current_user_web)):
    """O PDF como vai ficar (ordem, giro, cor e qualidade), para baixar antes de guardar. Nada é gravado."""
    _csrf(request, csrf_token)
    try:
        plan = _plan(plano)
        if plan is None:
            raise ScanError("Arrume as páginas antes de baixar o PDF.")
        pages = await _read_pages(paginas)
        pdf_bytes, _count = await run_in_threadpool(
            scanner_scans.build_from_plan, pages, plan, dpi=dpi, color=cor if cor in scanner_scans.COLORS else "",
            max_dpi=qualidade if 72 <= qualidade < 600 else None, compression=compressao,
        )
    except ScanError as exc:
        return _error(str(exc))
    base = re.sub(r"[^A-Za-z0-9._ -]+", "", unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()).strip()[:60] or "documento-digitalizado"
    return Response(pdf_bytes, media_type="application/pdf",
                    headers={"Content-Disposition": f'attachment; filename="{base}.pdf"', "Cache-Control": "private, no-store"})


@router.post("/digitalizacoes")
async def create(
    request: Request,
    paginas: list[UploadFile] = File(...),
    csrf_token: str = Form(""),
    modelo: str = Form(""),
    scanner: str = Form(""),
    origem: str = Form(""),
    destino: str = Form(""),
    tipo: str = Form(""),
    dpi: int = Form(300),
    tirar_brancas: bool = Form(True),
    plano: str = Form(""),
    cor: str = Form(""),
    qualidade: int = Form(0),
    compressao: str = Form("normal"),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    """Páginas → PDF → leitura → rascunho. Com `plano` (JSON), as páginas entram na ordem e no giro que a pessoa arrumou,
    misturando as do scanner com as de PDFs enviados."""
    _csrf(request, csrf_token)
    try:
        plan = _plan(plano)
        pages = await _read_pages(paginas)
        scan = await run_in_threadpool(
            scanner_scans.create_scan, db, organization_id=user.organization_id, user_id=user.id, pages=pages, scanner_model_id=modelo,
            scanner_name=scanner, source=origem, destination=destino, kind=tipo or None, dpi=dpi, remove_blank=tirar_brancas,
            plan=plan, color=cor, max_dpi=qualidade if 72 <= qualidade < 600 else None, compression=compressao,
        )
    except ScanError as exc:
        return _error(str(exc))
    return {"ok": True, "scan": scanner_scans.scan_preview(scan)}


@router.post("/pdf/paginas")
async def pdf_pages(request: Request, arquivo: UploadFile = File(...), csrf_token: str = Form(""), largura: int = Form(240),
                    pagina: int | None = Form(None), user: User = Depends(get_current_user_web)):
    """Miniatura de cada página de um PDF enviado, para separar e arrumar junto com as do scanner. Nada é guardado."""
    _csrf(request, csrf_token)
    data = await arquivo.read(scanner_scans.MAX_TOTAL_BYTES + 1)
    try:
        thumbs = await run_in_threadpool(scanner_scans.pdf_thumbs, data, largura, pagina)
    except ScanError as exc:
        return _error(str(exc))
    return {"ok": True, "pages": len(thumbs), "thumbs": thumbs}  # com `pagina`, só ela


@router.get("/digitalizacoes/{scan_id}")
def preview(scan_id: str, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return {"ok": True, "scan": scanner_scans.scan_preview(_scan(db, scan_id, user))}


@router.get("/digitalizacoes/{scan_id}/pdf")
def pdf(scan_id: str, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    scan = _scan(db, scan_id, user)
    if not scan.pdf:
        raise HTTPException(status_code=404, detail="Arquivo não encontrado.")
    return Response(scan.pdf, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="documento-{scan.id[:8]}.pdf"', "Cache-Control": "private, no-store"})


@router.post("/digitalizacoes/{scan_id}/confirmar")
def confirm(scan_id: str, request: Request, body: dict[str, Any] = Body(...), db: Session = Depends(get_db),
            user: User = Depends(get_current_user_web)):
    _csrf(request, body.get("csrf_token"))
    scan = _scan(db, scan_id, user)
    try:
        scanner_scans.confirm_scan(db, scan, body.get("fields") or {})
    except ScanError as exc:
        return _error(str(exc))
    return {"ok": True, "scan": scanner_scans.scan_preview(scan)}


@router.delete("/digitalizacoes/{scan_id}")
def discard(scan_id: str, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    _csrf(request)
    scan = _scan(db, scan_id, user)
    try:
        scanner_scans.discard_scan(db, scan)
    except ScanError as exc:
        return _error(str(exc))
    return {"ok": True}
