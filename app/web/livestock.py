"""SiSFarm Pecuária (web): Início, Pastos e piquetes, Animais e lotes, ficha do animal, entrada por planilha,
manejo no curral, pesagens, sanidade (vacinas, tratamentos e carências) e compra e venda de gado.

As páginas abrem com os dados em JSON (``<script type="application/json">``) e as ações respondem em
JSON. Toda ação que mexe no rebanho passa por prévia (``confirm: false``) antes de gravar.
Regras em app/services/livestock_herd.py, livestock_import.py, livestock_weights.py, livestock_health.py e
livestock_corral.py e livestock_trade.py.
"""

from __future__ import annotations

import json

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token, validate_csrf
from app.core.deps import get_current_user_web
from app.core.timezone import today_in_app_timezone
from app.db.session import get_db
from app.models import LivestockAnimal, Plot, User
from app.services import livestock, livestock_corral as corral, livestock_health as health, livestock_herd as herd, livestock_import
from app.services import livestock_breeding as breeding, livestock_costs as costs, livestock_grazing as grazing, livestock_trace as trace, livestock_trade as trade, livestock_weights as weights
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
    month = herd.parse_month(request.query_params.get("mes"), today)
    context["pk_state"] = herd.herd_state(db, farm, today, month)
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
    animal["weights"] = weights.animal_weights(db, farm, animal_id)
    animal["health"] = health.animal_health(db, farm, animal_id, today)
    lot_rows = weights.lot_rows(db, farm, today)
    animal["lot_gmd"] = next((r["gmd_text"] for r in lot_rows if r["id"] == animal["lot_id"]), "—")
    animal_obj = db.get(LivestockAnimal, animal_id)
    animal["trade"] = trade.animal_trade(db, farm, animal_obj) if animal_obj else {}
    context["animal"] = animal
    context["pk_state"] = {**state, "animal": animal, "products": health.stock_products(db, farm, today)}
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


@router.get("/pecuaria/curral")
def livestock_corral(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_corral.html", "livestock_corral", "Manejo no curral")
    if farm is None:
        return context
    today = today_in_app_timezone()
    context["pk_state"] = {**corral.state(db, farm, today), **corral.overview(db, farm, today), "user_id": user.id}
    return _render("livestock_corral.html", context)


@router.get("/pecuaria/reproducao")
def livestock_breeding(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_breeding.html", "livestock_breeding", "Estação de monta e IATF")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = breeding.overview(db, farm, today)
    data["history"] = breeding.history_map(db, farm, today, [r["id"] for r in data["matrizes"]])
    context["b"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_breeding.html", context)


@router.get("/pecuaria/partos")
def livestock_calving(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_calving.html", "livestock_calving", "Partos e desmama")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = breeding.calving(db, farm, today)
    context["c"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_calving.html", context)


@router.get("/pecuaria/rodizio")
def livestock_rotation(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_rotation.html", "livestock_rotation", "Rodízio de pastos")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = grazing.rotation(db, farm, today)
    context["r"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_rotation.html", context)


@router.get("/pecuaria/cocho")
def livestock_feeding(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_feeding.html", "livestock_feeding", "Suplementação no cocho")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = grazing.feeding(db, farm, today)
    context["c"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_feeding.html", context)


@router.get("/pecuaria/custos")
def livestock_costs(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_costs.html", "livestock_costs", "Custos do gado")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = costs.overview(db, farm, today, request.query_params.get("periodo"))
    context["k"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_costs.html", context)


@router.get("/pecuaria/custos/planilha.csv")
def livestock_costs_csv(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm = _farm(request, db, user)
    if farm is None:
        return web._redirect("/fazendas")
    rows = costs.csv_rows(db, farm, today_in_app_timezone(), request.query_params.get("periodo"))
    body = "\ufeff" + "\n".join(";".join('"' + str(c).replace('"', "'") + '"' for c in r) for r in rows)
    return Response(body, media_type="text/csv; charset=utf-8",
                    headers={**PRIVATE, "Content-Disposition": 'attachment; filename="custos-do-gado.csv"'})


@router.get("/pecuaria/indicadores")
def livestock_indicators(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_indicators.html", "livestock_indicators", "Indicadores")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = costs.indicators(db, farm, today, request.query_params.get("periodo"), request.query_params.get("lote"))
    context["i"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_indicators.html", context)


@router.get("/pecuaria/pesagens")
def livestock_weights(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_weights.html", "livestock_weights", "Pesagens")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = weights.summary(db, farm, today)
    context["w"] = data
    context["pk_state"] = {"farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat(), "chart": data["chart"],
                           "lots": data["lot_choices"], "arows": data["animals"], "animals": herd.herd_state(db, farm, today)["animals"]}
    return _render("livestock_weights.html", context)


@router.get("/pecuaria/sanidade")
def livestock_health(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    tab = request.query_params.get("aba") or ""
    farm, context = _page(request, db, user, "livestock_health.html", "livestock_carences" if tab == "carencias" else "livestock_health", "Vacinas e tratamentos")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = health.summary(db, farm, today)
    state = herd.herd_state(db, farm, today)
    context["h"] = data
    context["tab"] = tab if tab in ("calendario", "carencias", "aplicacoes", "produtos") else "calendario"
    context["pk_state"] = {"farm": state["farm"], "today": today.isoformat(), "products": health.stock_products(db, farm, today),
                           "animals": state["animals"], "lots": state["lots"], "rules": data["rules"],
                           "categories": [{"key": k, "label": v} for k, v in herd.CATEGORIES], "kinds": [{"key": k, "label": v} for k, v in health.KINDS.items()]}
    return _render("livestock_health.html", context)


@router.get("/pecuaria/vendas")
def livestock_sales(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_sales.html", "livestock_sales", "Vendas e GTA")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = trade.sales_summary(db, farm, today)
    context["v"] = data
    context["pk_state"] = {"farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat(), **trade.sale_state(db, farm, today),
                           "sales": data["rows"], "open_new": request.query_params.get("nova") == "1"}
    return _render("livestock_sales.html", context)


@router.get("/pecuaria/vendas/{sale_id}/fechar")
def livestock_sale_close_page(sale_id: int, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_sale_close.html", "livestock_sales", "Fechar abate")
    if farm is None:
        return context
    try:
        data = trade.close_state(db, farm, sale_id)
    except HerdError as exc:
        web._flash(request, "error", str(exc))
        return web._redirect("/pecuaria/vendas")
    context["c"] = data
    context["pk_state"] = {"farm": {"id": farm.id, "name": farm.name}, "today": today_in_app_timezone().isoformat(), **data}
    return _render("livestock_sale_close.html", context)


@router.get("/pecuaria/compras")
def livestock_purchases(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_purchases.html", "livestock_purchases", "Compras de gado")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = trade.purchases_summary(db, farm, today)
    context["b"] = data
    context["pk_state"] = {"farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat(), **trade.purchase_state(db, farm, today),
                           "purchases": data["rows"], "open_new": request.query_params.get("nova") == "1"}
    return _render("livestock_purchases.html", context)


@router.get("/pecuaria/documentos/{doc_id}")
def livestock_document(doc_id: int, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm = _farm(request, db, user)
    try:
        if farm is None:
            raise HerdError("Fazenda não encontrada.")
        doc = trade.get_document(db, farm, doc_id)
    except HerdError:
        return Response("Documento não encontrado.", status_code=404, headers=PRIVATE)
    safe = "".join(ch for ch in doc.filename if ch.isalnum() or ch in "._- ") or "documento"
    return Response(doc.file_data, media_type=doc.content_type, headers={**PRIVATE, "Content-Disposition": f'inline; filename="{safe}"'})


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


@router.post("/pecuaria/curral/conferir")
async def livestock_corral_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = corral.preview(db, farm, p, today, confirm=confirm, user_id=user.id)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/reproducao/protocolo")
async def livestock_protocol_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = breeding.protocol(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/reproducao/passo")
async def livestock_protocol_step(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: breeding.step_action(db, farm, p))


@router.post("/pecuaria/reproducao/estacao")
async def livestock_season_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: breeding.save_season(db, farm, p, today))


@router.post("/pecuaria/reproducao/decidir")
async def livestock_breeding_decide(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: breeding.decide(db, farm, p, user.id, today))


@router.post("/pecuaria/rodizio/mover")
async def livestock_rotation_move(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = grazing.move(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/rodizio/medir")
async def livestock_rotation_measure(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: grazing.measure(db, farm, p, user.id, today))


@router.post("/pecuaria/rodizio/tempos")
async def livestock_rotation_times(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: grazing.save_times(db, farm, p, today))


@router.post("/pecuaria/cocho/plano")
async def livestock_feed_plan(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: grazing.save_plan(db, farm, p, user.id, today))


@router.post("/pecuaria/cocho/abastecer")
async def livestock_feed(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = grazing.feed(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/cocho/desfazer")
async def livestock_feed_undo(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: grazing.undo_feed(db, farm, p.get("id")))


@router.post("/pecuaria/custos/ratear")
async def livestock_cost_share(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = costs.share(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/custos/desfazer")
async def livestock_cost_undo(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: costs.undo(db, farm, p.get("ref")))


@router.post("/pecuaria/pesagens/registrar")
async def livestock_weight(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = weights.record_single(db, farm, p.get("animal_id"), p.get("kg"), p.get("date"), user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/pesagens/meta")
async def livestock_weight_target(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        lot = weights.set_target(db, farm, p.get("lot_id"), p.get("kg"))
        return {"message": f"Meta do lote {lot.name}: {weights.kg_text(float(lot.target_weight_kg)) if lot.target_weight_kg else 'sem meta'}."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/pesagens/balanca")
async def livestock_scale_read(request: Request, arquivo: UploadFile = File(...), db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        farm = _farm(request, db, user)
        if farm is None:
            raise HerdError("Marque Pecuária de corte nas atividades de uma fazenda primeiro.")
        content = await arquivo.read(MAX_UPLOAD + 1)
        if len(content) > MAX_UPLOAD:
            raise HerdError("O arquivo passa de 8 MB.")
        return _json({"ok": True, **weights.read_scale(db, farm, arquivo.filename or "", content, today_in_app_timezone())})
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 400)


@router.post("/pecuaria/pesagens/balanca/confirmar")
async def livestock_scale_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: weights.save_scale(db, farm, p, user.id, today))


@router.post("/pecuaria/sanidade/produto")
async def livestock_product_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        prod = health.save_product(db, farm, p)
        view = next((x for x in health.stock_products(db, farm, today) if x["input_id"] == prod.input_id), None)
        return {"product": view, "message": f"{view['name'] if view else 'Produto'}: dose e carência salvas."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/sanidade/aplicar")
async def livestock_apply(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = health.apply(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/sanidade/regra")
async def livestock_rule(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        if p.get("delete"):
            return {"message": health.delete_rule(db, farm, p.get("id"))}
        rule = health.save_rule(db, farm, p, herd._opt_id(p.get("id")))
        return {"message": f"Regra {rule.title} salva no calendário."}
    return await _action(request, db, user, run)


@router.post("/pecuaria/sanidade/tarefa")
async def livestock_task(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: {"message": health.close_task(db, farm, p.get("id"), p.get("status") or "feito")})


@router.post("/pecuaria/vendas/conferir")
async def livestock_sale_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = trade.sale_preview(db, farm, p, today, confirm=confirm, user_id=user.id)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/vendas/{sale_id}/fechar")
async def livestock_sale_close(sale_id: int, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = trade.close_preview(db, farm, sale_id, p, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/vendas/{sale_id}/romaneio")
async def livestock_sale_romaneio(sale_id: int, request: Request, arquivo: UploadFile = File(...), db: Session = Depends(get_db),
                                  user: User = Depends(get_current_user_web)):
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        farm = _farm(request, db, user)
        if farm is None:
            raise HerdError("Marque Pecuária de corte nas atividades de uma fazenda primeiro.")
        content = await arquivo.read(MAX_UPLOAD + 1)
        if len(content) > MAX_UPLOAD:
            raise HerdError("O arquivo passa de 8 MB.")
        return _json(trade.read_romaneio(db, farm, sale_id, arquivo.filename or "", content))
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 400)


@router.post("/pecuaria/compras/conferir")
async def livestock_purchase_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = trade.purchase_preview(db, farm, p, today, confirm=confirm, user_id=user.id)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/documentos")
async def livestock_document_upload(request: Request, owner_type: str = Form(...), owner_id: int = Form(...), kind: str = Form(...),
                                    arquivo: UploadFile = File(...), db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        farm = _farm(request, db, user)
        if farm is None:
            raise HerdError("Marque Pecuária de corte nas atividades de uma fazenda primeiro.")
        content = await arquivo.read(trade.DOC_MAX_BYTES + 1)
        doc = trade.save_document(db, farm, owner_type, owner_id, kind, arquivo.filename or "", arquivo.content_type or "", content)
        db.commit()
        return _json({"ok": True, "id": doc.id, "message": f"{trade.DOC_KINDS[kind]} anexada."})
    except ValueError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)


def state_json(data) -> str:
    """JSON seguro para ir dentro de <script type="application/json">."""
    return json.dumps(data, ensure_ascii=False).replace("</", "<\\/")


# ---------------------------------------------------------------- etapa 7: rastreabilidade e equipamentos


@router.get("/pecuaria/rastreabilidade")
def livestock_trace_page(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_trace.html", "livestock_trace", "Identificação e brincos")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = trace.overview(db, farm, today)
    context["t"] = data
    context["pk_state"] = {**data, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_trace.html", context)


@router.get("/pecuaria/rastreabilidade/planilha.csv")
def livestock_trace_csv(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm = _farm(request, db, user)
    if farm is None:
        return web._redirect("/fazendas")
    return Response("﻿" + trace.csv_text(db, farm, today_in_app_timezone()), media_type="text/csv; charset=utf-8",
                    headers={**PRIVATE, "Content-Disposition": 'attachment; filename="rastreabilidade.csv"'})


@router.get("/pecuaria/rastreabilidade/ficha/{animal_id}")
def livestock_trace_sheet(animal_id: int, request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm = _farm(request, db, user)
    if farm is None:
        return web._redirect("/fazendas")
    try:
        data = trace.timeline(db, farm, animal_id, today_in_app_timezone())
    except HerdError as exc:
        return _json({"ok": False, "error": str(exc)}, 404)
    if request.query_params.get("formato") == "json":
        return _json({"ok": True, **data})
    return web.templates.TemplateResponse(request, "livestock_trace_sheet.html", {"f": data, "request": request}, headers=PRIVATE)


@router.post("/pecuaria/rastreabilidade/colocar")
async def livestock_trace_assign(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, farm, today):
        confirm = bool(p.get("confirm"))
        result = trace.assign(db, farm, p, user.id, today, confirm=confirm)
        if not confirm:
            db.rollback()
        return result
    return await _action(request, db, user, run)


@router.post("/pecuaria/rastreabilidade/perdido")
async def livestock_trace_lost(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: trace.lost(db, farm, p, user.id, today))


@router.post("/pecuaria/rastreabilidade/faixa")
async def livestock_trace_range(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: trace.save_range(db, farm, p, user.id, today))


@router.get("/pecuaria/equipamentos")
def livestock_devices_page(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    farm, context = _page(request, db, user, "livestock_devices.html", "livestock_devices", "Equipamentos")
    if farm is None:
        return context
    today = today_in_app_timezone()
    data = trace.devices(db, farm, today)
    context["e"] = data
    animals = [{"id": a.id, "tag": a.tag or "", "sisbov": a.sisbov or ""} for a in herd._active(db, farm)]
    context["pk_state"] = {**data, "animals": animals, "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat()}
    return _render("livestock_devices.html", context)


@router.post("/pecuaria/equipamentos/salvar")
async def livestock_device_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: trace.save_device(db, farm, p, user.id))


@router.post("/pecuaria/equipamentos/remover")
async def livestock_device_remove(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: trace.remove_device(db, farm, p))


@router.post("/pecuaria/equipamentos/leitura")
async def livestock_device_read(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, farm, today: trace.device_read(db, farm, p))
