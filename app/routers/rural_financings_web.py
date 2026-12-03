"""Rotas web do módulo de Financiamentos Rurais (/gestao-financeira/financiamentos)."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy.orm import Session, joinedload

from app.core.csrf import validate_csrf
from app.core.deps import get_csrf_token, get_current_user_web
from app.core.timezone import app_now, today_in_app_timezone
from app.db.session import get_db
from app.models import (
    FinanceAccount,
    RuralFinancing,
    RuralFinancingDisbursement,
    RuralFinancingDocument,
    RuralFinancingInstallment,
    User,
)
from app.services.finance_overview import compute_finance_account_card_balances
from app.services.rural_financing_rates import (
    DOC_CATEGORIES,
    GUARANTEE_TYPE_OPTIONS,
    INSTRUMENT_OPTIONS,
    PROGRAM_PRESETS_META,
    RESOURCE_ORIGIN_OPTIONS,
    RURAL_BANKS,
    get_bank_meta,
    get_reference_rates_bundle,
    seed_rural_financing_reference_tables,
)
from app.services.rural_financing_service import (
    add_financing_documents,
    confirm_disbursement_release,
    create_rural_financing,
    delete_rural_financing,
    has_extract_entries,
    register_extra_amortization,
    revert_financing_installment,
    settle_financing_installment,
    update_rural_financing,
)
from app.services.rural_financing_report import (
    MODELS,
    build_report,
    count_pdf_pages,
    report_pdf,
    report_preview,
    report_xlsx,
    resolve_options,
)
from app.services.rural_financing_state import build_financings_state

router = APIRouter(tags=["financiamentos-rurais-web"])

BASE_URL = "/gestao-financeira/financiamentos"
MULTI_SEASON = "Multissafra (Investimento)"


def _web():
    from app.web import routes as web_routes

    return web_routes


def _parse_br_decimal(raw: Any, default: float = 0.0) -> float:
    if raw is None:
        return default
    text = str(raw).strip()
    if not text:
        return default
    cleaned = text.replace("R$", "").replace("%", "").replace(" ", "")
    if "," in cleaned:
        cleaned = cleaned.replace(".", "").replace(",", ".")
    try:
        return float(cleaned)
    except ValueError:
        return default


def _parse_iso_date(raw: Any, fallback: date | None = None) -> date | None:
    text = str(raw or "").strip()
    if not text:
        return fallback
    try:
        return date.fromisoformat(text)
    except ValueError:
        return fallback


def _farm_accounts_payload(repo, farm_id: int) -> list[dict[str, Any]]:
    accounts = repo.list_finance_accounts(farm_id=farm_id)
    transactions = repo.list_finance_transactions(farm_id=farm_id)
    balances, _ = compute_finance_account_card_balances(accounts, transactions)
    return [
        {
            "id": acc.id,
            "name": acc.account_name,
            "bank": acc.bank_name,
            "code": acc.bank_code,
            "balance": round(float(balances.get(int(acc.id), 0.0)), 2),
        }
        for acc in accounts
    ]


def _get_scoped_financing(db: Session, financing_id: int, farm_id: int) -> RuralFinancing | None:
    return (
        db.query(RuralFinancing)
        .options(
            joinedload(RuralFinancing.finance_account),
            joinedload(RuralFinancing.season),
            joinedload(RuralFinancing.disbursements).joinedload(RuralFinancingDisbursement.finance_account),
            joinedload(RuralFinancing.installments).joinedload(RuralFinancingInstallment.paid_account),
            joinedload(RuralFinancing.documents),
            joinedload(RuralFinancing.extra_amortizations),
        )
        .filter(RuralFinancing.id == financing_id, RuralFinancing.farm_id == farm_id)
        .first()
    )


def _wants_json(request: Request) -> bool:
    return getattr(request, "headers", {}).get("x-requested-with") == "fetch"


def _finish(
    request: Request, db: Session, repo, farm_id: int, url: str, *, message: str = "", error: str = "", **extra: Any
):
    """Resposta de uma ação: dados atualizados para a tela, ou aviso e volta para a página."""
    if _wants_json(request):
        if error:
            return JSONResponse({"ok": False, "error": error}, status_code=422)
        state = build_financings_state(db, farm_id=farm_id, accounts=_farm_accounts_payload(repo, farm_id))
        return JSONResponse({"ok": True, "message": message, "state": state, **extra})
    web = _web()
    web._flash(request, "error" if error else "success", error or message)
    return web._redirect(url)


def _page_data(db: Session, repo, scope: dict[str, Any], today: date) -> dict[str, Any]:
    farm, season = scope["active_farm"], scope.get("active_season")
    seasons = [s.name for s in repo.list_crop_seasons(farm_id=farm.id)]
    if season:
        seasons = [season.name] + [n for n in seasons if n != season.name]
    return {
        **build_financings_state(db, farm_id=farm.id, accounts=_farm_accounts_payload(repo, farm.id)),
        "today": today.isoformat(),
        "farm": farm.name,
        "banks": [{"id": b["code"], "name": b["name"]} for b in RURAL_BANKS],
        "refs": get_reference_rates_bundle(db, today, allow_remote=False),
        "seasons": seasons + [MULTI_SEASON],
        "cats": DOC_CATEGORIES,
        "instrs": INSTRUMENT_OPTIONS,
        "origins": RESOURCE_ORIGIN_OPTIONS,
        "guars": GUARANTEE_TYPE_OPTIONS,
    }


def _render_app(
    request: Request, db: Session, user: User, csrf_token: str, *, title: str, boot: dict[str, Any], financing_id: int | None = None
):
    web = _web()
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    farm = scope.get("active_farm")
    data = None
    if farm:
        seed_rural_financing_reference_tables(db)
        data = {**_page_data(db, repo, scope, today_in_app_timezone()), "boot": boot}
        if financing_id is not None:
            contract = next((c for c in data["cs"] if c["id"] == financing_id), None)
            if not contract:
                web._flash(request, "error", "Financiamento não encontrado nesta fazenda.")
                return web._redirect(BASE_URL)
            title = contract["title"] if boot["scr"] == "det" else title
    elif boot["scr"] != "list":
        web._flash(request, "error", "Selecione uma fazenda ativa.")
        return web._redirect(BASE_URL)
    return web.templates.TemplateResponse(
        "rural_financings.html",
        web._base_context(request, user, csrf_token, "finance_financings", title=title, _repo=repo, fr_data=data),
    )


@router.get("/gestao-financeira/financiamentos")
def rural_financings_list_page(
    request: Request,
    filtro: str = "todos",
    busca: str = "",
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    boot = {"scr": "list", "filter": {"ativos": "and", "aguardando": "lib", "quitados": "qui"}.get(filtro, "todos"), "q": busca}
    return _render_app(request, db, user, csrf_token, title="Financiamentos rurais", boot=boot)


@router.get("/gestao-financeira/financiamentos/novo")
def rural_financing_new_page(
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    return _render_app(request, db, user, csrf_token, title="Novo financiamento", boot={"scr": "wiz"})


def _report(request: Request, db: Session) -> tuple[dict[str, Any], date]:
    web = _web()
    repo = web._repository(db)
    farm = web._global_scope_context(request, repo).get("active_farm")
    if not farm:
        raise ValueError("Selecione uma fazenda ativa.")
    today = today_in_app_timezone()
    state = build_financings_state(db, farm_id=farm.id, accounts=_farm_accounts_payload(repo, farm.id))
    options = resolve_options(dict(request.query_params), state, today)
    report = build_report(state, options, farm_name=farm.name, today=today)
    if not report["count"]:
        raise ValueError("Não há nada para mostrar nesta escolha.")
    return report, today


def _issuer(user: User) -> str:
    return user.display_name or user.name or user.email


@router.get("/gestao-financeira/financiamentos/relatorio/previa")
def rural_financings_report_preview(
    request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    try:
        report, _ = _report(request, db)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)})
    pdf = report_pdf(report, issued_at=app_now(), issued_by=_issuer(user))
    return JSONResponse(report_preview(report, count_pdf_pages(pdf)), headers={"Cache-Control": "no-store"})


def _report_file(request: Request, db: Session, user: User, kind: str):
    try:
        report, today = _report(request, db)
    except ValueError as exc:
        web = _web()
        web._flash(request, "error", str(exc))
        return web._redirect(BASE_URL)
    name = f"{MODELS[report['model']][2]}-{today:%Y-%m-%d}.{kind}"
    if kind == "pdf":
        content = report_pdf(report, issued_at=app_now(), issued_by=_issuer(user))
        media, disposition = "application/pdf", "inline"
    else:
        content = report_xlsx(report)
        media, disposition = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "attachment"
    return Response(
        content=content,
        media_type=media,
        headers={"Content-Disposition": f'{disposition}; filename="{name}"', "Cache-Control": "no-store"},
    )


@router.get("/gestao-financeira/financiamentos/relatorio.pdf")
def rural_financings_report_pdf(
    request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    return _report_file(request, db, user, "pdf")


@router.get("/gestao-financeira/financiamentos/relatorio.xlsx")
def rural_financings_report_xlsx(
    request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    return _report_file(request, db, user, "xlsx")


@router.get("/gestao-financeira/financiamentos/api/referencias")
def rural_financing_references_api(
    request: Request,
    data: str | None = None,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    """Retorna taxas do Plano Safra e índices BCB (IRP, CDI, IPCA, SELIC, TLP, TR) pela data da contratação."""
    del request, user
    seed_rural_financing_reference_tables(db)
    ref_date = _parse_iso_date(data, today_in_app_timezone()) or today_in_app_timezone()
    bundle = get_reference_rates_bundle(db, ref_date, allow_remote=True)
    return JSONResponse(bundle)


@router.post("/gestao-financeira/financiamentos/conta-rapida")
async def rural_financing_quick_account_action(
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    """Cadastra uma conta bancária via gaveta lateral sem sair do wizard de Financiamentos."""
    del user
    web = _web()
    form = await request.form()
    csrf = str(form.get("csrf_token") or "")
    validate_csrf(request, csrf)
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    farm = scope.get("active_farm")
    if farm is None:
        return JSONResponse({"error": "Selecione uma fazenda ativa."}, status_code=400)

    text = lambda k: str(form.get(k) or "").strip()  # noqa: E731
    name = text("nome")
    bank_code = text("bank_code")
    if not name or not bank_code:
        return JSONResponse({"error": "Informe o nome da conta e escolha o banco para continuar."}, status_code=422)

    bank_meta = get_bank_meta(bank_code)
    saldo_val = _parse_br_decimal(text("saldo"), 0.0)
    saldo_date = _parse_iso_date(text("saldo_em"), today_in_app_timezone()) or today_in_app_timezone()
    existing = repo.list_finance_accounts(farm_id=farm.id)

    account = FinanceAccount(
        farm_id=farm.id,
        account_name=name[:180],
        initial_balance_date=saldo_date,
        initial_balance=saldo_val,
        bank_code=bank_meta["code"][:12],
        bank_name=bank_meta["name"][:180],
        branch_number=text("agencia")[:30] or None,
        account_number=text("numero")[:60] or None,
        is_default=not existing,
        display_order=max((int(a.display_order or 0) for a in existing), default=-1) + 1,
        created_at=app_now(),
    )
    db.add(account)
    db.commit()
    return JSONResponse(
        {
            "id": account.id,
            "name": account.account_name,
            "bank": account.bank_name,
            "code": account.bank_code,
            "balance": round(float(account.initial_balance or 0.0), 2),
        }
    )


def _missing(request: Request, text: str = "Financiamento não encontrado nesta fazenda."):
    if _wants_json(request):
        return JSONResponse({"ok": False, "error": text}, status_code=404)
    web = _web()
    web._flash(request, "error", text)
    return web._redirect(BASE_URL)


def _contract_payload(form, season) -> dict[str, Any]:
    """Campos do cadastro e da edição do contrato."""
    text = lambda k, d="": str(form.get(k) or d).strip()  # noqa: E731
    number = lambda k, d: int(text(k)) if text(k).isdigit() else d  # noqa: E731
    today = today_in_app_timezone()
    contract_date = _parse_iso_date(text("contract_date"), today) or today
    custom_rows, categories = None, []
    try:
        parsed = json.loads(text("custom_schedule_json") or "null")
        if isinstance(parsed, list):
            custom_rows = [
                {"due_date": _parse_iso_date(r.get("due_date")), "amount": _parse_br_decimal(r.get("amount"), 0.0)}
                for r in parsed
                if isinstance(r, dict)
            ]
        parsed = json.loads(text("doc_categories_json") or "[]")
        categories = [str(c) for c in parsed] if isinstance(parsed, list) else []
    except ValueError:
        pass
    line_key = text("line_key", "outro")
    preset = next((p for p in PROGRAM_PRESETS_META if p["key"] == line_key), None)
    indexer = text("indexer", "Prefixada")
    return {
        "title": text("title"),
        "line_key": line_key if preset else "outro",
        "line_name": preset["name"] if preset else text("line_name", "Outra linha"),
        "resource_origin": text("resource_origin", RESOURCE_ORIGIN_OPTIONS[0]),
        "purpose": text("purpose", "Custeio"),
        "instrument": text("instrument", INSTRUMENT_OPTIONS[0]),
        "contract_number": text("contract_number"),
        "contract_bank_code": text("contract_bank_code", "001"),
        "contract_branch": text("contract_branch"),
        "finance_account_id": number("finance_account_id", None),
        "season_label": text("season_label") or (season.name if season else ""),
        "contract_date": contract_date,
        "principal": round(_parse_br_decimal(text("principal"), 0.0), 2),
        "rate_annual": round(_parse_br_decimal(text("rate_annual"), 0.0), 4),
        "indexer": indexer,
        "release_status": text("release_status", "liberado"),
        "release_date": _parse_iso_date(text("release_date"), contract_date),
        "tranche1_pct": number("tranche1_pct", 60),
        "tranche1_amount": _parse_br_decimal(text("tranche1_amount"), 0.0),
        "tranche2_date": _parse_iso_date(text("tranche2_date")),
        "fee_proagro": _parse_br_decimal(text("fee_proagro"), 0.0),
        "fee_iof": _parse_br_decimal(text("fee_iof"), 0.0),
        "fee_tac": _parse_br_decimal(text("fee_tac"), 0.0),
        "fee_mode": text("fee_mode", "separate"),
        "frequency": text("frequency", "anual"),
        "installments_count": number("installments_count", 1),
        "first_due_date": _parse_iso_date(text("first_due_date")),
        "amortization": text("amortization", "sac"),
        "interest_during_grace": text("interest_during_grace") in {"1", "true", "on", "sim"},
        "interest_calc_mode": text("interest_calc_mode", "integral"),
        "guarantee_type": text("guarantee_type"),
        "guarantee_detail": text("guarantee_detail"),
        "insurance_info": text("insurance_info"),
        "notes": text("notes"),
        "doc_category": text("doc_category", DOC_CATEGORIES[0]),
        "doc_categories": categories,
        "custom_rows": custom_rows,
    }


@router.post("/gestao-financeira/financiamentos")
async def create_rural_financing_action(
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    form = await request.form()
    validate_csrf(request, str(form.get("csrf_token") or ""))
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    active_farm = scope.get("active_farm")
    active_season = scope.get("active_season")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa para cadastrar financiamentos.")

    uploaded_files: list[tuple[str, str, bytes]] = []
    for item in form.getlist("attachments"):
        if hasattr(item, "read") and getattr(item, "filename", ""):
            data = await item.read()
            if data:
                uploaded_files.append((item.filename, getattr(item, "content_type", "application/octet-stream") or "application/octet-stream", data))

    payload = _contract_payload(form, active_season)
    if not payload["first_due_date"]:
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/novo", error="Informe a data da primeira parcela.")

    try:
        financing = create_rural_financing(
            db,
            farm_id=active_farm.id,
            season_id=active_season.id if active_season else None,
            payload=payload,
            uploaded_files=uploaded_files,
        )
    except ValueError as exc:
        db.rollback()
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/novo", error=str(exc))

    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing.id}",
        message=f'Financiamento "{financing.title}" cadastrado.', id=financing.id,
    )


@router.get("/gestao-financeira/financiamentos/{financing_id}")
def rural_financing_detail_page(
    request: Request,
    financing_id: int,
    tab: str = "parcelas",
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    boot = {"scr": "det", "cid": financing_id, "tab": tab}
    return _render_app(request, db, user, csrf_token, title="Financiamento", boot=boot, financing_id=financing_id)


@router.get("/gestao-financeira/financiamentos/{financing_id}/editar")
def rural_financing_edit_page(
    request: Request,
    financing_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    boot = {"scr": "edit", "cid": financing_id}
    return _render_app(request, db, user, csrf_token, title="Editar contrato", boot=boot, financing_id=financing_id)


@router.post("/gestao-financeira/financiamentos/{financing_id}/editar")
async def update_rural_financing_action(
    request: Request,
    financing_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    form = await request.form()
    validate_csrf(request, str(form.get("csrf_token") or ""))
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    financing = _get_scoped_financing(db, financing_id, active_farm.id) if active_farm else None
    if not financing:
        return _missing(request)
    payload = _contract_payload(form, None)
    url = f"{BASE_URL}/{financing_id}"
    if not payload["first_due_date"] or not _parse_iso_date(form.get("contract_date")):
        return _finish(request, db, repo, active_farm.id, f"{url}/editar", error="Informe as datas do contrato.")
    if payload["line_key"] == financing.line_key and financing.line_key == "outro":
        payload["line_name"] = financing.line_name
    try:
        update_rural_financing(db, financing, payload)
    except ValueError as exc:
        db.rollback()
        return _finish(request, db, repo, active_farm.id, f"{url}/editar", error=str(exc))
    return _finish(request, db, repo, active_farm.id, f"{url}?tab=cadastro", message="Contrato atualizado.")


@router.post("/gestao-financeira/financiamentos/{financing_id}/liberacoes/{disb_id}/confirmar")
def confirm_rural_financing_release_action(
    request: Request,
    financing_id: int,
    disb_id: int,
    csrf_token: str = Form(...),
    released_date: str = Form(...),
    account_id: int = Form(...),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    disb = (
        db.query(RuralFinancingDisbursement)
        .filter(RuralFinancingDisbursement.id == disb_id, RuralFinancingDisbursement.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not disb:
        return _missing(request, "Liberação não encontrada.")

    rel_dt = _parse_iso_date(released_date)
    if not rel_dt:
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=liberacoes", error="Informe uma data válida para o crédito na conta.")

    try:
        confirm_disbursement_release(db, financing, disb, released_date=rel_dt, account_id=account_id)
    except ValueError as exc:
        db.rollback()
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=liberacoes", error=str(exc))
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=liberacoes",
        message="Dinheiro no Extrato e parcelas no Contas a pagar.",
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/parcelas/{inst_id}/quitar")
def settle_rural_financing_installment_action(
    request: Request,
    financing_id: int,
    inst_id: int,
    csrf_token: str = Form(...),
    paid_at: str = Form(...),
    paid_amount: str | None = Form(None),
    paid_account_id: int | None = Form(None),
    payment_notes: str | None = Form(None),
    accept_discount: str | None = Form(None),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    inst = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.id == inst_id, RuralFinancingInstallment.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not inst:
        return _missing(request, "Parcela não encontrada.")

    paid_dt = _parse_iso_date(paid_at)
    if not paid_dt:
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas", error="Informe uma data válida para o pagamento.")

    amt = _parse_br_decimal(paid_amount, float(inst.total_amount or 0.0))
    try:
        settle_financing_installment(
            db,
            financing,
            inst,
            paid_at=paid_dt,
            paid_amount=amt,
            paid_account_id=paid_account_id,
            payment_notes=payment_notes,
            accept_discount=accept_discount == "1",
        )
    except ValueError as exc:
        db.rollback()
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas", error=str(exc))
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas",
        message="Pagamento registrado no Extrato e no Contas a pagar.",
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/parcelas/{inst_id}/estornar")
def revert_rural_financing_installment_action(
    request: Request,
    financing_id: int,
    inst_id: int,
    csrf_token: str = Form(...),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    inst = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.id == inst_id, RuralFinancingInstallment.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not inst:
        return _missing(request, "Parcela não encontrada.")

    revert_financing_installment(db, financing, inst)
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas", message="Pagamento desfeito."
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/amortizacao-extra")
def extra_amortization_action(
    request: Request,
    financing_id: int,
    csrf_token: str = Form(...),
    payment_date: str = Form(...),
    amount: str = Form(...),
    account_id: int = Form(...),
    notes: str | None = Form(None),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        return _missing(request, "Financiamento não encontrado.")

    pay_dt = _parse_iso_date(payment_date)
    if not pay_dt:
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas", error="Informe uma data válida.")

    try:
        register_extra_amortization(
            db,
            financing,
            payment_date=pay_dt,
            amount=_parse_br_decimal(amount, 0.0),
            account_id=account_id,
            notes=notes,
        )
    except ValueError as exc:
        db.rollback()
        return _finish(request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas", error=str(exc))
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=parcelas",
        message="Adiantamento registrado. Juros recalculados.",
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/documentos")
async def upload_rural_financing_documents_action(
    request: Request,
    financing_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    form = await request.form()
    validate_csrf(request, str(form.get("csrf_token") or ""))
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        return _missing(request, "Financiamento não encontrado.")

    category = str(form.get("category") or DOC_CATEGORIES[0]).strip()
    if category == "Outro":
        return _finish(
            request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=documentos",
            error="Escreva do que se trata o documento.",
        )
    files: list[tuple[str, str, bytes]] = []
    for item in form.getlist("attachments"):
        if hasattr(item, "read") and getattr(item, "filename", ""):
            data = await item.read()
            if data:
                files.append((item.filename, getattr(item, "content_type", "application/octet-stream") or "application/octet-stream", data))

    added = add_financing_documents(db, financing, files, category)
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=documentos",
        message="Documento guardado." if added == 1 else f"{added} documentos guardados.",
        error="" if added else "Escolha ao menos um arquivo de até 15 MB.",
    )


@router.get("/gestao-financeira/financiamentos/documentos/{doc_id}")
def download_rural_financing_document(
    request: Request,
    doc_id: int,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return Response(status_code=404)

    doc = (
        db.query(RuralFinancingDocument)
        .options(joinedload(RuralFinancingDocument.financing))
        .filter(RuralFinancingDocument.id == doc_id)
        .first()
    )
    if not doc or not doc.financing or doc.financing.farm_id != active_farm.id:
        return Response(status_code=404)

    safe_name = doc.filename.replace('"', "").replace("\n", "").replace("\r", "")
    return Response(
        content=doc.file_data,
        media_type=doc.content_type or "application/octet-stream",
        headers={"Content-Disposition": f'inline; filename="{safe_name}"'},
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/documentos/{doc_id}/excluir")
def delete_rural_financing_document_action(
    request: Request,
    financing_id: int,
    doc_id: int,
    csrf_token: str = Form(...),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    doc = (
        db.query(RuralFinancingDocument)
        .options(joinedload(RuralFinancingDocument.financing))
        .filter(RuralFinancingDocument.id == doc_id, RuralFinancingDocument.financing_id == financing_id)
        .first()
    )
    if doc and doc.financing and doc.financing.farm_id == active_farm.id:
        db.delete(doc)
        db.commit()
    return _finish(
        request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}?tab=documentos", message="Documento removido."
    )


@router.post("/gestao-financeira/financiamentos/{financing_id}/excluir")
def delete_rural_financing_action(
    request: Request,
    financing_id: int,
    csrf_token: str = Form(...),
    ciente: str | None = Form(None),
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
):
    del user
    web = _web()
    validate_csrf(request, csrf_token)
    repo = web._repository(db)
    active_farm = web._global_scope_context(request, repo).get("active_farm")
    if not active_farm:
        return _missing(request, "Selecione uma fazenda ativa.")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        return _missing(request, "Financiamento não encontrado.")

    if has_extract_entries(financing) and ciente != "1":
        return _finish(
            request, db, repo, active_farm.id, f"{BASE_URL}/{financing_id}",
            error="Este contrato tem lançamentos no Extrato. Marque que está ciente para excluir.",
        )
    delete_rural_financing(db, financing)
    return _finish(request, db, repo, active_farm.id, BASE_URL, message="Contrato excluído.")
