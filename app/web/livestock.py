"""SiSFarm Pecuária (web): Início, Pastos e piquetes, Animais e lotes, ficha do animal e entrada por planilha.

As páginas abrem com os dados em JSON (``<script type="application/json">``) e as ações respondem em
JSON. Toda ação que mexe no rebanho passa por prévia (``confirm: false``) antes de gravar.
Regras em app/services/livestock_herd.py e app/services/livestock_import.py.
"""

from __future__ import annotations

import json

from fastapi import APIRouter, Depends, File, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token, validate_csrf
from app.core.deps import get_current_user_web
from app.core.timezone import today_in_app_timezone
from app.db.session import get_db
from app.models import Plot, User
from app.services import livestock, livestock_herd as herd, livestock_import
from app.services.livestock_herd import HerdError
from app.services.user_preferences import merge_user_preferences
from app.web import routes as web

router = APIRouter()
PRIVATE = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"}
MAX_UPLOAD = 8 * 1024 * 1024


def _json(data, status: int = 200):
    return JSONResponse(data, status_code=status, headers=PRIVATE)


def _farm(request: Request, db: Session, user: User):
    return herd.farm_for(db, user, request.query_params.get("fazenda"), request.session)


def _page(request: Request, db: Session, user: User, template: str, page: str, title: str, **extra):
    """Abre uma página da Pecuária; sem fazenda com pecuária, leva a marcar a atividade."""
    farm = _farm(request, db, user)
    if farm is None:
        web._flash(request, "error", "Para usar a Pecuária, abra a fazenda, toque em Editar nos dados principais e marque Pecuária de corte em Atividades.")
        return None, web._redirect("/fazendas")
    repo = web._repository(db)
    context = web._base_context(request, user, ensure_csrf_token(request), page, _repo=repo, title=title,
                                livestock_farm=farm, livestock_farm_list=livestock.livestock_farms(db, user.organization_id))
    if context.get("system_area") != livestock.LIVESTOCK:
        # Quem abre o endereço direto passa a usar o lado da Pecuária.
        _, serialized = merge_user_preferences(user, {"system_area": livestock.LIVESTOCK})
        repo.update(user, {"preferences_json": serialized})
        context["system_area"] = livestock.LIVESTOCK
    context.update(extra)
    return farm, context


def _render(template: str, context: dict):
    return web.templates.TemplateResponse(context["request"], template, context, headers=PRIVATE)


async def _action(request: Request, db: Session, user: User, fn):
    """Confere CSRF, roda a regra e devolve JSON com mensagem clara (nada fica gravado se der erro)."""
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        payload = await request.json()
        farm = _farm(request, db, user)
        if farm is None:
            raise HerdError("Marque Pecuária de corte nas atividades de uma fazenda primeiro.")
        result = fn(payload if isinstance(payload, dict) else {}, farm, today_in_app_timezone())
        db.commit()
        return _json({"ok": True, **(result or {})})
    except ValueError as exc:  # HerdError e dados inválidos
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)


# ---------------------------------------------------------------- páginas


@router.get("/pecuaria")
def livestock_home(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_home.html", "livestock_home", "Início da Pecuária")
    if farm is None:
        return context
    context["herd"] = herd.summary(db, farm, today_in_app_timezone())
    context["today_label"] = today_in_app_timezone().strftime("%d/%m/%Y")
    return _render("livestock_home.html", context)


@router.get("/pecuaria/pastos")
def livestock_pastures(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_pastures.html", "livestock_pastures", "Pastos e piquetes")
    if farm is None:
        return context
    today = today_in_app_timezone()
    plots = db.query(Plot).filter(Plot.farm_id == farm.id).all()
    state = herd.herd_state(db, farm, today)
    context["pk_state"] = {
        "farm": {"id": farm.id, "name": farm.name, "boundary": herd._geometry(farm.boundary_geojson)},
        "pastures": herd.pasture_rows(db, farm, today),
        "plots": [g for g in (herd._geometry(p.boundary_geojson) for p in plots) if g],
        "lots": state["lots"], "loose": state["loose"], "grasses": list(herd.GRASSES), "waters": list(herd.WATERS),
        "animals": state["animals"], "causes": state["causes"], "farms": state["farms"],
        "summary": herd.summary(db, farm, today), "today": today.isoformat(),
    }
    context["google_maps_web_key"] = (get_settings().google_maps_api_key or "").strip()
    return _render("livestock_pastures.html", context)


@router.get("/pecuaria/animais")
def livestock_animals(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_animals.html", "livestock_animals", "Animais e lotes")
    if farm is None:
        return context
    today = today_in_app_timezone()
    context["pk_state"] = herd.herd_state(db, farm, today)
    context["herd"] = herd.summary(db, farm, today)
    return _render("livestock_animals.html", context)


@router.get("/pecuaria/animais/{animal_id}")
def livestock_animal(animal_id: int, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_animal.html", "livestock_animals", "Ficha do animal")
    if farm is None:
        return context
    today = today_in_app_timezone()
    try:
        animal = herd.animal_detail(db, farm, animal_id, today)
    except HerdError as exc:
        web._flash(request, "error", str(exc))
        return web._redirect("/pecuaria/animais")
    state = herd.herd_state(db, farm, today)
    context["animal"] = animal
    context["pk_state"] = {**state, "animal": animal}
    return _render("livestock_animal.html", context)


@router.get("/pecuaria/entrada")
def livestock_import_page(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_import.html", "livestock_import", "Entrada por planilha")
    if farm is None:
        return context
    context["pk_state"] = {"farm": {"id": farm.id, "name": farm.name}, "today": today_in_app_timezone().isoformat(),
                           "columns": [label for _, label, _ in livestock_import.COLUMNS]}
    context["import_columns"] = livestock_import.COLUMNS
    return _render("livestock_import.html", context)


@router.get("/pecuaria/entrada/modelo.csv")
def livestock_import_template(user: User = Depends(get_current_user_web)):
    return Response(livestock_import.template_csv(), media_type="text/csv; charset=utf-8",
                    headers={**PRIVATE, "Content-Disposition": 'attachment; filename="planilha-modelo-rebanho.csv"'})


# ---------------------------------------------------------------- ações


@router.post("/pecuaria/pastos")
async def livestock_save_pasture(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        pasture = herd.save_pasture(db, farm, herd.pasture_data(p), herd._opt_id(p.get("id")))
        return {"id": pasture.id, "message": f"{pasture.name} salvo."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/pastos/arquivar")
async def livestock_archive_pasture(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: {
        "message": f"{herd.archive_pasture(db, farm, herd._opt_id(p.get('id')) or 0)} saiu da lista de pastos."})


@router.post("/pecuaria/lotes")
async def livestock_save_lot(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        lot = herd.save_lot(db, farm, p, today, herd._opt_id(p.get("id")))
        return {"id": lot.id, "message": f"Lote {lot.name} salvo."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/animais")
async def livestock_save_animal(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        if herd._opt_id(p.get("id")):
            animal = herd.update_animal(db, farm, herd._opt_id(p.get("id")), p, today)
            return {"id": animal.id, "message": "Dados do animal salvos."}
        animal = herd.create_animal(db, farm, p, user.id, today)
        return {"id": animal.id, "message": f"{herd.tag_label(animal) if animal.tag else 'Animal'} entrou no rebanho."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/movimentos")
async def livestock_movement(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        result = herd.movement(db, farm, p, user.id, today, confirm=bool(p.get("confirm")))
        if not p.get("confirm"):
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/entrada/ler")
async def livestock_import_read(request: Request, arquivo: UploadFile = File(...), db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        farm = _farm(request, db, user)
        if farm is None:
            raise HerdError("Marque Pecuária de corte nas atividades de uma fazenda primeiro.")
        content = await arquivo.read(MAX_UPLOAD + 1)
        if len(content) > MAX_UPLOAD:
            raise HerdError("A planilha passa de 8 MB. Divida em partes menores.")
        return _json({"ok": True, **livestock_import.read(db, farm, arquivo.filename or "", content, today_in_app_timezone())})
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 400)


@router.post("/pecuaria/entrada/confirmar")
async def livestock_import_confirm(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        apply = bool(p.get("confirm"))
        result = livestock_import.confirm(db, farm, p, user.id, today, apply=apply)
        if not apply:
            db.rollback()
        return result
    return await _action(request, db, user, run)


def state_json(data) -> str:
    """JSON seguro para ir dentro de <script type="application/json">."""
    return json.dumps(data, ensure_ascii=False).replace("</", "<\\/")
