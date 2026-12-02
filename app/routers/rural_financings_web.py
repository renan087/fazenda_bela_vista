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
    FinanceTransaction,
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
    RESOURCE_ORIGIN_OPTIONS,
    RURAL_BANKS,
    get_bank_meta,
    get_reference_rates_bundle,
    seed_rural_financing_reference_tables,
)
from app.services.rural_financing_service import (
    add_financing_documents,
    build_financings_overview,
    compute_contract_stats,
    confirm_disbursement_release,
    create_rural_financing,
    delete_rural_financing,
    register_extra_amortization,
    revert_financing_installment,
    settle_financing_installment,
)

router = APIRouter(tags=["financiamentos-rurais-web"])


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


def _contract_extract_rows(db: Session, financing: RuralFinancing) -> list[dict[str, Any]]:
    """Lista todas as movimentações reais geradas por este financiamento no Extrato financeiro."""
    tx_ids: set[int] = set()
    for d in financing.disbursements:
        if d.credit_transaction_id:
            tx_ids.add(d.credit_transaction_id)
        if d.fee_transaction_id:
            tx_ids.add(d.fee_transaction_id)
    for e in financing.extra_amortizations:
        if e.finance_transaction_id:
            tx_ids.add(e.finance_transaction_id)

    rows: list[dict[str, Any]] = []
    if tx_ids:
        txs = (
            db.query(FinanceTransaction)
            .options(joinedload(FinanceTransaction.finance_account))
            .filter(FinanceTransaction.id.in_(tx_ids))
            .all()
        )
        for tx in txs:
            is_credit = (tx.operation_type or "").lower() == "receita"
            rows.append(
                {
                    "date": tx.launch_date,
                    "title": tx.product_service,
                    "detail": tx.description or tx.category,
                    "account": tx.finance_account.account_name if tx.finance_account else "—",
                    "credit": float(tx.amount or 0) if is_credit else 0.0,
                    "debit": 0.0 if is_credit else float(tx.amount or 0),
                }
            )

    for inst in financing.installments:
        if inst.status == "pago" and inst.paid_at and float(inst.total_amount or 0) > 0:
            lbl = "Carência · só juros" if inst.is_grace else f"Parcela {inst.amort_index or inst.sequence_number}/{financing.capital_installments_count}"
            rows.append(
                {
                    "date": inst.paid_at,
                    "title": f"{lbl} · {financing.title}",
                    "detail": inst.payment_notes or f"{financing.contract_bank_name} · {financing.contract_number or ''}".strip(" ·"),
                    "account": inst.paid_account.account_name if inst.paid_account else (financing.finance_account.account_name if financing.finance_account else "—"),
                    "credit": 0.0,
                    "debit": float(inst.total_amount or 0),
                }
            )

    rows.sort(key=lambda r: r["date"], reverse=True)
    return rows


@router.get("/gestao-financeira/financiamentos")
def rural_financings_list_page(
    request: Request,
    filtro: str = "todos",
    busca: str = "",
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    web = _web()
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    active_farm = scope.get("active_farm")
    today = today_in_app_timezone()

    seed_rural_financing_reference_tables(db)
    overview = (
        build_financings_overview(db, farm_id=active_farm.id, status_filter=filtro, search_query=busca)
        if active_farm
        else None
    )
    refs_bundle = get_reference_rates_bundle(db, today, allow_remote=False)

    return web.templates.TemplateResponse(
        "rural_financings.html",
        web._base_context(
            request,
            user,
            csrf_token,
            "finance_financings",
            title="Financiamentos rurais",
            _repo=repo,
            rf_overview=overview,
            rf_today=today,
            rf_refs_json=json.dumps(refs_bundle, ensure_ascii=False),
            rf_banks=RURAL_BANKS,
        ),
    )


@router.get("/gestao-financeira/financiamentos/novo")
def rural_financing_new_page(
    request: Request,
    sim_principal: str | None = None,
    sim_base: str | None = None,
    sim_first: str | None = None,
    sim_indexer: str | None = None,
    sim_rate: str | None = None,
    sim_freq: str | None = None,
    sim_count: str | None = None,
    sim_amort: str | None = None,
    sim_grace: str | None = None,
    sim_mode: str | None = None,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    web = _web()
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    active_farm = scope.get("active_farm")
    active_season = scope.get("active_season")
    today = today_in_app_timezone()

    seed_rural_financing_reference_tables(db)
    initial_date = _parse_iso_date(sim_base, today) or today
    refs_bundle = get_reference_rates_bundle(db, initial_date, allow_remote=False)
    accounts = _farm_accounts_payload(repo, active_farm.id) if active_farm else []
    seasons = repo.list_crop_seasons(farm_id=active_farm.id) if active_farm else []

    prefill = {
        "has_sim": bool(sim_principal),
        "principal": _parse_br_decimal(sim_principal, 0.0) if sim_principal else 0.0,
        "contract_date": initial_date.isoformat(),
        "first_due_date": (_parse_iso_date(sim_first) or date(initial_date.year + 1, initial_date.month, min(initial_date.day, 28))).isoformat(),
        "indexer": (sim_indexer or "Prefixada").strip(),
        "rate_annual": _parse_br_decimal(sim_rate, None) if sim_rate is not None else None,
        "frequency": (sim_freq or "anual").strip().lower(),
        "installments_count": int(sim_count) if (sim_count and sim_count.isdigit()) else 1,
        "amortization": (sim_amort or "sac").strip().lower(),
        "interest_during_grace": (sim_grace != "0"),
        "interest_calc_mode": (sim_mode or "integral").strip().lower(),
        "active_season_name": active_season.name if active_season else "",
    }

    return web.templates.TemplateResponse(
        "rural_financing_form.html",
        web._base_context(
            request,
            user,
            csrf_token,
            "finance_financings",
            title="Novo financiamento rural",
            _repo=repo,
            rf_today=today,
            rf_accounts=accounts,
            rf_accounts_json=json.dumps(accounts, ensure_ascii=False),
            rf_banks=RURAL_BANKS,
            rf_banks_json=json.dumps(RURAL_BANKS, ensure_ascii=False),
            rf_instruments=INSTRUMENT_OPTIONS,
            rf_origins=RESOURCE_ORIGIN_OPTIONS,
            rf_guarantees=GUARANTEE_TYPE_OPTIONS,
            rf_doc_categories=DOC_CATEGORIES,
            rf_seasons=seasons,
            rf_refs_json=json.dumps(refs_bundle, ensure_ascii=False),
            rf_prefill_json=json.dumps(prefill, ensure_ascii=False),
        ),
    )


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
        web._flash(request, "error", "Selecione uma fazenda ativa para cadastrar financiamentos.")
        return web._redirect("/gestao-financeira/financiamentos")

    text = lambda k, d="": str(form.get(k) or d).strip()  # noqa: E731
    today = today_in_app_timezone()
    contract_date = _parse_iso_date(text("contract_date"), today) or today
    first_due_date = _parse_iso_date(text("first_due_date"))
    if not first_due_date:
        web._flash(request, "error", "Informe a data do 1º vencimento do valor financiado.")
        return web._redirect("/gestao-financeira/financiamentos/novo")

    custom_rows = None
    raw_custom = text("custom_schedule_json")
    if raw_custom:
        try:
            parsed = json.loads(raw_custom)
            if isinstance(parsed, list):
                custom_rows = [
                    {
                        "due_date": _parse_iso_date(r.get("due_date")),
                        "amount": _parse_br_decimal(r.get("amount"), 0.0),
                    }
                    for r in parsed
                    if isinstance(r, dict)
                ]
        except Exception:
            custom_rows = None

    uploaded_files: list[tuple[str, str, bytes]] = []
    for item in form.getlist("attachments"):
        if hasattr(item, "read") and getattr(item, "filename", ""):
            data = await item.read()
            if data:
                uploaded_files.append((item.filename, getattr(item, "content_type", "application/octet-stream") or "application/octet-stream", data))

    payload = {
        "title": text("title"),
        "line_key": text("line_key", "outro"),
        "line_name": text("line_name", "Personalizado / Outro"),
        "resource_origin": text("resource_origin", "Controlados (Plano Safra)"),
        "purpose": text("purpose", "Custeio"),
        "instrument": text("instrument", INSTRUMENT_OPTIONS[0]),
        "contract_number": text("contract_number"),
        "contract_bank_code": text("contract_bank_code", "001"),
        "contract_branch": text("contract_branch"),
        "finance_account_id": int(text("finance_account_id")) if text("finance_account_id").isdigit() else None,
        "season_label": text("season_label") or (active_season.name if active_season else ""),
        "contract_date": contract_date,
        "principal": _parse_br_decimal(text("principal"), 0.0),
        "rate_annual": _parse_br_decimal(text("rate_annual"), 0.0),
        "indexer": text("indexer", "Prefixada"),
        "release_status": text("release_status", "liberado"),
        "release_date": _parse_iso_date(text("release_date"), contract_date),
        "tranche1_pct": int(text("tranche1_pct")) if text("tranche1_pct").isdigit() else 60,
        "tranche2_date": _parse_iso_date(text("tranche2_date")),
        "fee_proagro": _parse_br_decimal(text("fee_proagro"), 0.0),
        "fee_iof": _parse_br_decimal(text("fee_iof"), 0.0),
        "fee_tac": _parse_br_decimal(text("fee_tac"), 0.0),
        "fee_mode": text("fee_mode", "separate"),
        "frequency": text("frequency", "anual"),
        "installments_count": int(text("installments_count")) if text("installments_count").isdigit() else 1,
        "first_due_date": first_due_date,
        "amortization": text("amortization", "sac"),
        "interest_during_grace": text("interest_during_grace") in {"1", "true", "on", "sim"},
        "interest_calc_mode": text("interest_calc_mode", "integral"),
        "guarantee_type": text("guarantee_type"),
        "guarantee_detail": text("guarantee_detail"),
        "insurance_info": text("insurance_info"),
        "notes": text("notes"),
        "doc_category": text("doc_category", DOC_CATEGORIES[0]),
        "custom_rows": custom_rows,
    }

    try:
        financing = create_rural_financing(
            db,
            farm_id=active_farm.id,
            season_id=active_season.id if active_season else None,
            payload=payload,
            uploaded_files=uploaded_files,
        )
    except ValueError as exc:
        web._flash(request, "error", str(exc))
        return web._redirect("/gestao-financeira/financiamentos/novo")

    web._flash(request, "success", f'Financiamento "{financing.title}" cadastrado e integrado ao Financeiro!')
    return web._redirect(f"/gestao-financeira/financiamentos/{financing.id}")


@router.get("/gestao-financeira/financiamentos/{financing_id}")
def rural_financing_detail_page(
    request: Request,
    financing_id: int,
    tab: str = "parcelas",
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    web = _web()
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    active_farm = scope.get("active_farm")
    if not active_farm:
        web._flash(request, "error", "Selecione uma fazenda ativa.")
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        web._flash(request, "error", "Financiamento não encontrado nesta fazenda.")
        return web._redirect("/gestao-financeira/financiamentos")

    today = today_in_app_timezone()
    stats = compute_contract_stats(financing, today)
    extract_rows = _contract_extract_rows(db, financing)
    accounts = _farm_accounts_payload(repo, active_farm.id)
    pending_disb = next((d for d in financing.disbursements if d.status != "liberado"), None)
    active_tab = tab if tab in {"parcelas", "liberacoes", "documentos", "cadastro"} else "parcelas"

    return web.templates.TemplateResponse(
        "rural_financing_detail.html",
        web._base_context(
            request,
            user,
            csrf_token,
            "finance_financings",
            title=financing.title,
            _repo=repo,
            rf=financing,
            rf_stats=stats,
            rf_extract_rows=extract_rows,
            rf_accounts=accounts,
            rf_accounts_json=json.dumps(accounts, ensure_ascii=False),
            rf_pending_disb=pending_disb,
            rf_tab=active_tab,
            rf_today=today,
            rf_doc_categories=DOC_CATEGORIES,
        ),
    )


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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    disb = (
        db.query(RuralFinancingDisbursement)
        .filter(RuralFinancingDisbursement.id == disb_id, RuralFinancingDisbursement.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not disb:
        web._flash(request, "error", "Liberação não encontrada.")
        return web._redirect("/gestao-financeira/financiamentos")

    rel_dt = _parse_iso_date(released_date)
    if not rel_dt:
        web._flash(request, "error", "Informe uma data válida para o crédito na conta.")
        return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=liberacoes")

    try:
        confirm_disbursement_release(db, financing, disb, released_date=rel_dt, account_id=account_id)
        web._flash(request, "success", "Liberação confirmada e lançada no Extrato financeiro!")
    except ValueError as exc:
        web._flash(request, "error", str(exc))
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=liberacoes")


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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    inst = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.id == inst_id, RuralFinancingInstallment.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not inst:
        web._flash(request, "error", "Parcela não encontrada.")
        return web._redirect("/gestao-financeira/financiamentos")

    paid_dt = _parse_iso_date(paid_at)
    if not paid_dt:
        web._flash(request, "error", "Informe uma data válida para o pagamento.")
        return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=parcelas")

    amt = _parse_br_decimal(paid_amount, float(inst.total_amount or 0.0))
    try:
        recalc = settle_financing_installment(
            db,
            financing,
            inst,
            paid_at=paid_dt,
            paid_amount=amt,
            paid_account_id=paid_account_id,
            payment_notes=payment_notes,
            accept_discount=accept_discount == "1",
        )
        if recalc:
            val_fmt = f"{recalc['interest']:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
            web._flash(
                request,
                "success",
                f"Parcela paga e debitada no Extrato! Próximo juros ({recalc['due_date'].strftime('%d/%m/%Y')}) recalculado para R$ {val_fmt}.",
            )
        else:
            web._flash(request, "success", "Parcela paga, baixada no Contas a Pagar e debitada no Extrato!")
    except ValueError as exc:
        web._flash(request, "error", str(exc))
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=parcelas")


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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    inst = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.id == inst_id, RuralFinancingInstallment.financing_id == financing_id)
        .first()
        if financing
        else None
    )
    if not financing or not inst:
        web._flash(request, "error", "Parcela não encontrada.")
        return web._redirect("/gestao-financeira/financiamentos")

    revert_financing_installment(db, financing, inst)
    web._flash(request, "success", "Pagamento estornado, Contas a Pagar sincronizado e juros futuros recalculados.")
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=parcelas")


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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        web._flash(request, "error", "Financiamento não encontrado.")
        return web._redirect("/gestao-financeira/financiamentos")

    pay_dt = _parse_iso_date(payment_date)
    if not pay_dt:
        web._flash(request, "error", "Informe uma data válida.")
        return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=parcelas")

    try:
        register_extra_amortization(
            db,
            financing,
            payment_date=pay_dt,
            amount=_parse_br_decimal(amount, 0.0),
            account_id=account_id,
            notes=notes,
        )
        web._flash(request, "success", "Amortização extraordinária lançada no Extrato e abatida das últimas parcelas!")
    except ValueError as exc:
        web._flash(request, "error", str(exc))
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=parcelas")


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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        web._flash(request, "error", "Financiamento não encontrado.")
        return web._redirect("/gestao-financeira/financiamentos")

    category = str(form.get("category") or DOC_CATEGORIES[0]).strip()
    files: list[tuple[str, str, bytes]] = []
    for item in form.getlist("attachments"):
        if hasattr(item, "read") and getattr(item, "filename", ""):
            data = await item.read()
            if data:
                files.append((item.filename, getattr(item, "content_type", "application/octet-stream") or "application/octet-stream", data))

    added = add_financing_documents(db, financing, files, category)
    if added:
        web._flash(request, "success", f"{added} documento(s) anexado(s) ao contrato.")
    else:
        web._flash(request, "error", "Selecione ao menos um arquivo válido (até 15 MB).")
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=documentos")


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
        return web._redirect("/gestao-financeira/financiamentos")

    doc = (
        db.query(RuralFinancingDocument)
        .options(joinedload(RuralFinancingDocument.financing))
        .filter(RuralFinancingDocument.id == doc_id, RuralFinancingDocument.financing_id == financing_id)
        .first()
    )
    if doc and doc.financing and doc.financing.farm_id == active_farm.id:
        db.delete(doc)
        db.commit()
        web._flash(request, "success", "Documento removido do contrato.")
    return web._redirect(f"/gestao-financeira/financiamentos/{financing_id}?tab=documentos")


@router.post("/gestao-financeira/financiamentos/{financing_id}/excluir")
def delete_rural_financing_action(
    request: Request,
    financing_id: int,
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
        return web._redirect("/gestao-financeira/financiamentos")

    financing = _get_scoped_financing(db, financing_id, active_farm.id)
    if not financing:
        web._flash(request, "error", "Financiamento não encontrado.")
        return web._redirect("/gestao-financeira/financiamentos")

    title = financing.title
    delete_rural_financing(db, financing)
    web._flash(request, "success", f'Financiamento "{title}" excluído junto aos lançamentos vinculados.')
    return web._redirect("/gestao-financeira/financiamentos")
