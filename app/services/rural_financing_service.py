"""Serviço completo de Financiamentos Rurais integrado ao Extrato e Contas a Pagar do SiSFarm."""

from __future__ import annotations

from datetime import date
from typing import Any

from sqlalchemy.orm import Session, joinedload

from app.core.timezone import app_now
from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.finance_transaction_installment import FinanceTransactionInstallment
from app.models.rural_financing import (
    RuralFinancing,
    RuralFinancingDisbursement,
    RuralFinancingDocument,
    RuralFinancingExtraAmortization,
    RuralFinancingInstallment,
)
from app.services.rural_financing_calc import (
    compute_financing_terms,
    effective_annual_rate,
    freq_label,
    generate_financing_schedule,
    mcr_pro_rata_factor,
    round2,
)
from app.services.rural_financing_rates import (
    DOC_CATEGORIES,
    get_bank_meta,
    get_economic_indexes_for_date,
)

FINANCING_SOURCE_LABEL = "Financiamento Rural"
MAX_DOC_SIZE_BYTES = 15 * 1024 * 1024  # 15 MB


def _f(value: Any) -> float:
    return float(value or 0.0)


def _brl(value: float) -> str:
    return "R$ " + f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def auto_financing_title(contract_date: date) -> str:
    """Nome sugerido pelo Plano Safra (julho a junho)."""
    start = contract_date.year if contract_date.month >= 7 else contract_date.year - 1
    return f"Financiamento {start}/{start + 1}"


def _check_schedule_input(
    *,
    principal: float,
    eff_rate: float,
    frequency: str,
    count: int,
    first_due_date: date,
    amortization: str,
    base_date: date,
    interest_during_grace: bool,
    interest_calc_mode: str,
    rows: list[dict[str, Any]],
) -> None:
    """Confere o cronograma antes de gravar: 1º vencimento depois do dinheiro e, se digitado à mão, total fechado."""
    if first_due_date <= base_date:
        raise ValueError(f"A primeira parcela precisa vencer depois de {base_date.strftime('%d/%m/%Y')}.")
    if amortization != "personalizado" or frequency == "unica":
        return
    reference = generate_financing_schedule(
        principal=principal,
        rate_annual=eff_rate,
        frequency=frequency,
        count=count,
        first_due_date=first_due_date,
        amortization="sac",
        base_date=base_date,
        interest_during_grace=interest_during_grace,
        interest_calc_mode=interest_calc_mode,
    )
    diff = round2(sum(r["principal_amount"] for r in reference) - sum(r["principal_amount"] for r in rows))
    if abs(diff) >= 0.01:
        raise ValueError(
            f"{'Faltam' if diff > 0 else 'Sobram'} {_brl(abs(diff))} para fechar o valor financiado. Ajuste os totais das parcelas."
        )
    dues = [r["due_date"] for r in rows]
    if any(b <= a for a, b in zip(dues, dues[1:])):
        raise ValueError("Cada parcela precisa vencer depois da anterior. Confira as datas.")


def _create_disbursement_transactions(
    db: Session,
    financing: RuralFinancing,
    disb: RuralFinancingDisbursement,
) -> None:
    """Gera o lançamento positivo (+) da liberação e, se separado, o débito (-) dos encargos no Extrato."""
    if disb.status != "liberado" or not disb.released_date or not disb.finance_account_id:
        return
    now = app_now()
    gross = round2(_f(disb.gross_amount))
    total_fees = round2(_f(disb.fee_proagro) + _f(disb.fee_iof) + _f(disb.fee_tac))
    doc_ref = financing.contract_number or f"FIN-{financing.id}"

    fee_parts: list[str] = []
    if _f(disb.fee_proagro) > 0:
        fee_parts.append("Seguro/PROAGRO")
    if _f(disb.fee_iof) > 0:
        fee_parts.append("IOF")
    if _f(disb.fee_tac) > 0:
        fee_parts.append("TAC/Cartório")

    if disb.fee_mode == "net" and total_fees > 0:
        credit_amt = round2(max(0.0, gross - total_fees))
        credit_tx = FinanceTransaction(
            farm_id=financing.farm_id,
            season_id=financing.season_id,
            finance_account_id=disb.finance_account_id,
            operation_type="receita",
            launch_date=disb.released_date,
            amount=credit_amt,
            category="Liberação de Financiamento Rural",
            product_service=f"Liberação líquida · {financing.title}"[:180],
            description=(
                f"{financing.contract_bank_name} · {doc_ref} · {disb.label} "
                f"(bruto R$ {gross:,.2f} - encargos R$ {total_fees:,.2f})"
            ),
            counterparty_name=financing.contract_bank_name,
            document_number=doc_ref,
            payment_method="Crédito bancário",
            payment_condition="a_vista",
            installment_count=1,
            source=FINANCING_SOURCE_LABEL,
            created_at=now,
        )
        db.add(credit_tx)
        db.flush()
        disb.credit_transaction_id = credit_tx.id
        disb.fee_transaction_id = None
        return

    credit_tx = FinanceTransaction(
        farm_id=financing.farm_id,
        season_id=financing.season_id,
        finance_account_id=disb.finance_account_id,
        operation_type="receita",
        launch_date=disb.released_date,
        amount=gross,
        category="Liberação de Financiamento Rural",
        product_service=f"Liberação de crédito · {financing.title}"[:180],
        description=f"{financing.contract_bank_name} · {doc_ref} · {disb.label}",
        counterparty_name=financing.contract_bank_name,
        document_number=doc_ref,
        payment_method="Crédito bancário",
        payment_condition="a_vista",
        installment_count=1,
        source=FINANCING_SOURCE_LABEL,
        created_at=now,
    )
    db.add(credit_tx)
    db.flush()
    disb.credit_transaction_id = credit_tx.id

    if total_fees > 0:
        fee_tx = FinanceTransaction(
            farm_id=financing.farm_id,
            season_id=financing.season_id,
            finance_account_id=disb.finance_account_id,
            operation_type="despesa",
            launch_date=disb.released_date,
            amount=total_fees,
            category="Encargos de Financiamento Rural",
            product_service=f"Encargos na contratação · {financing.title}"[:180],
            description=f"{' + '.join(fee_parts)} · {financing.contract_bank_name} · {doc_ref}",
            counterparty_name=financing.contract_bank_name,
            document_number=doc_ref,
            payment_method="Débito bancário",
            payment_condition="a_vista",
            installment_count=1,
            source=FINANCING_SOURCE_LABEL,
            created_at=now,
        )
        db.add(fee_tx)
        db.flush()
        disb.fee_transaction_id = fee_tx.id


def _create_payables_for_financing(
    db: Session,
    financing: RuralFinancing,
    installments: list[RuralFinancingInstallment],
) -> None:
    """Cria a FinanceTransaction (despesa a prazo) e as parcelas no Contas a Pagar para vencimentos > R$ 0,00."""
    payable_rows = [row for row in installments if _f(row.total_amount) > 0]
    if not payable_rows or not financing.finance_account_id:
        return
    now = app_now()
    total_payable = round2(sum(_f(r.total_amount) for r in payable_rows))
    doc_ref = financing.contract_number or f"FIN-{financing.id}"

    pay_tx = FinanceTransaction(
        farm_id=financing.farm_id,
        season_id=financing.season_id,
        finance_account_id=financing.finance_account_id,
        operation_type="despesa",
        launch_date=financing.contract_date,
        amount=total_payable,
        category=f"Financiamento Rural · {financing.purpose}"[:160],
        product_service=financing.title[:180],
        description=f"{financing.contract_bank_name} · {financing.line_name} · {doc_ref} ({freq_label(financing.frequency)})",
        counterparty_name=financing.contract_bank_name,
        document_number=doc_ref,
        payment_method="Débito / Boleto",
        payment_condition="a_prazo",
        installment_count=len(payable_rows),
        installment_frequency=financing.frequency if financing.frequency in {"mensal", "trimestral", "semestral", "anual"} else "anual",
        first_installment_date=payable_rows[0].due_date,
        source=FINANCING_SOURCE_LABEL,
        created_at=now,
    )
    db.add(pay_tx)
    db.flush()
    financing.payables_transaction_id = pay_tx.id

    for idx, f_inst in enumerate(payable_rows, start=1):
        p_inst = FinanceTransactionInstallment(
            finance_transaction_id=pay_tx.id,
            installment_number=idx,
            due_date=f_inst.due_date,
            amount=round2(_f(f_inst.total_amount)),
            status="pendente",
            created_at=now,
        )
        db.add(p_inst)
        db.flush()
        f_inst.finance_installment_id = p_inst.id


def _add_installments(
    db: Session, financing: RuralFinancing, schedule_rows: list[dict[str, Any]]
) -> list[RuralFinancingInstallment]:
    now = app_now()
    models = [
        RuralFinancingInstallment(
            financing_id=financing.id,
            sequence_number=r["sequence_number"],
            amort_index=r["amort_index"],
            is_grace=r["is_grace"],
            due_date=r["due_date"],
            days_count=r["days_count"],
            principal_amount=r["principal_amount"],
            interest_amount=r["interest_amount"],
            total_amount=r["total_amount"],
            status=r["status"],
            created_at=now,
        )
        for r in schedule_rows
    ]
    db.add_all(models)
    db.flush()
    return models


def create_rural_financing(
    db: Session,
    *,
    farm_id: int,
    season_id: int | None,
    payload: dict[str, Any],
    uploaded_files: list[tuple[str, str, bytes]] | None = None,
) -> RuralFinancing:
    """Cadastra o contrato completo, gera liberações no Extrato, parcelas no Contas a Pagar e anexos."""
    contract_date: date = payload["contract_date"]
    release_status = (payload.get("release_status") or "liberado").strip().lower()
    release_date: date | None = payload.get("release_date") or contract_date
    if release_status != "aguardando" and release_date and release_date < contract_date:
        raise ValueError(
            f"A data do crédito na conta não pode ser anterior à data do contrato ({contract_date.strftime('%d/%m/%Y')})."
        )
    tranche2_date: date | None = payload.get("tranche2_date")
    if release_status == "tranches" and tranche2_date and tranche2_date < contract_date:
        raise ValueError(
            f"A previsão da 2ª tranche não pode ser anterior à data do contrato ({contract_date.strftime('%d/%m/%Y')})."
        )

    principal = round2(float(payload.get("principal") or 0))
    if principal <= 0:
        raise ValueError("Informe um valor contratado maior que zero.")

    account_id = payload.get("finance_account_id")
    if not account_id:
        raise ValueError("Selecione ou cadastre uma conta bancária vinculada no SiSFarm.")

    account = db.query(FinanceAccount).filter(FinanceAccount.id == int(account_id), FinanceAccount.farm_id == farm_id).first()
    if not account:
        raise ValueError("A conta bancária selecionada não pertence à fazenda ativa.")

    bank_meta = get_bank_meta(payload.get("contract_bank_code"))
    indexer_id = (payload.get("indexer") or "Prefixada").strip()
    indexes = get_economic_indexes_for_date(db, contract_date, allow_remote=True)
    idx_meta = next((i for i in indexes if i["id"].upper() == indexer_id.upper()), indexes[0])
    contract_rate = round(max(0.0, float(payload.get("rate_annual") or 0.0)), 4)
    idx_rate = round(float(idx_meta["rate_annual"]), 4)
    eff_rate = effective_annual_rate(contract_rate, idx_rate)

    frequency = (payload.get("frequency") or "anual").strip().lower()
    amortization = (payload.get("amortization") or "sac").strip().lower()
    capital_count = 1 if frequency == "unica" else max(1, min(120, int(payload.get("installments_count") or 1)))
    first_due_date: date = payload["first_due_date"]

    base_calc_date = release_date if (release_status != "aguardando" and release_date) else contract_date
    terms = compute_financing_terms(base_calc_date, first_due_date, frequency, capital_count)
    interest_during_grace = bool(payload.get("interest_during_grace", True))
    interest_calc_mode = (payload.get("interest_calc_mode") or "integral").strip().lower()
    if interest_calc_mode not in {"integral", "proporcional"}:
        interest_calc_mode = "integral"

    fee_proagro = round2(max(0.0, float(payload.get("fee_proagro") or 0.0)))
    fee_iof = round2(max(0.0, float(payload.get("fee_iof") or 0.0)))
    fee_tac = round2(max(0.0, float(payload.get("fee_tac") or 0.0)))
    fee_mode = "net" if (payload.get("fee_mode") or "").strip().lower() == "net" else "separate"
    total_fees = round2(fee_proagro + fee_iof + fee_tac)

    first_part = principal
    if release_status == "tranches":
        if payload.get("tranche1_amount"):
            first_part = round2(float(payload["tranche1_amount"]))
        else:
            first_part = round2(principal * max(10, min(90, int(payload.get("tranche1_pct") or 60))) / 100.0)
        if not 0 < first_part < principal:
            raise ValueError("O valor que já caiu precisa ser menor que o total financiado.")
    if total_fees > 0 and total_fees >= first_part:
        raise ValueError("As taxas não podem passar do valor liberado.")

    schedule_rows = generate_financing_schedule(
        principal=principal,
        rate_annual=eff_rate,
        frequency=frequency,
        count=capital_count,
        first_due_date=first_due_date,
        amortization=amortization,
        base_date=base_calc_date,
        interest_during_grace=interest_during_grace,
        interest_calc_mode=interest_calc_mode,
        custom_rows=payload.get("custom_rows"),
    )
    _check_schedule_input(
        principal=principal,
        eff_rate=eff_rate,
        frequency=frequency,
        count=capital_count,
        first_due_date=first_due_date,
        amortization=amortization,
        base_date=base_calc_date,
        interest_during_grace=interest_during_grace,
        interest_calc_mode=interest_calc_mode,
        rows=schedule_rows,
    )

    now = app_now()
    financing = RuralFinancing(
        farm_id=farm_id,
        season_id=season_id,
        finance_account_id=account.id,
        title=((payload.get("title") or "").strip() or auto_financing_title(contract_date))[:200],
        line_key=(payload.get("line_key") or "outro").strip(),
        line_name=(payload.get("line_name") or "Personalizado / Outro").strip(),
        resource_origin=(payload.get("resource_origin") or "Controlados (Plano Safra)").strip(),
        purpose=(payload.get("purpose") or "Custeio").strip(),
        instrument=(payload.get("instrument") or "CCR — Cédula de Crédito Rural").strip(),
        contract_number=(payload.get("contract_number") or "").strip() or None,
        contract_bank_code=bank_meta["code"],
        contract_bank_name=bank_meta["name"],
        contract_branch=(payload.get("contract_branch") or "").strip() or None,
        season_label=(payload.get("season_label") or "").strip() or None,
        contract_date=contract_date,
        principal=principal,
        rate_annual=contract_rate,
        indexer=idx_meta["id"],
        indexer_rate_snapshot=idx_rate,
        effective_rate_annual=eff_rate,
        amortization=amortization,
        frequency=frequency,
        capital_installments_count=capital_count,
        first_due_date=first_due_date,
        grace_months=terms["grace_months"],
        interest_during_grace=interest_during_grace,
        interest_calc_mode=interest_calc_mode,
        guarantee_type=(payload.get("guarantee_type") or "").strip() or None,
        guarantee_detail=(payload.get("guarantee_detail") or "").strip() or None,
        insurance_info=(payload.get("insurance_info") or "").strip() or None,
        notes=(payload.get("notes") or "").strip() or None,
        created_at=now,
        updated_at=now,
    )
    db.add(financing)
    db.flush()

    disbursements: list[RuralFinancingDisbursement] = []
    if release_status == "tranches":
        amt1 = first_part
        amt2 = round2(principal - amt1)
        d1 = RuralFinancingDisbursement(
            financing_id=financing.id,
            finance_account_id=account.id,
            label="Primeira parte",
            scheduled_date=release_date or contract_date,
            released_date=release_date or contract_date,
            gross_amount=amt1,
            fee_proagro=fee_proagro,
            fee_iof=fee_iof,
            fee_tac=fee_tac,
            fee_mode=fee_mode,
            status="liberado",
            created_at=now,
        )
        d2 = RuralFinancingDisbursement(
            financing_id=financing.id,
            finance_account_id=account.id,
            label="Segunda parte",
            scheduled_date=tranche2_date or contract_date,
            released_date=None,
            gross_amount=amt2,
            fee_proagro=0,
            fee_iof=0,
            fee_tac=0,
            fee_mode=fee_mode,
            status="aguardando",
            created_at=now,
        )
        db.add_all([d1, d2])
        db.flush()
        disbursements = [d1, d2]
    else:
        d1 = RuralFinancingDisbursement(
            financing_id=financing.id,
            finance_account_id=account.id,
            label="Valor total",
            scheduled_date=release_date or contract_date,
            released_date=(release_date or contract_date) if release_status == "liberado" else None,
            gross_amount=principal,
            fee_proagro=fee_proagro,
            fee_iof=fee_iof,
            fee_tac=fee_tac,
            fee_mode=fee_mode,
            status="liberado" if release_status == "liberado" else "aguardando",
            created_at=now,
        )
        db.add(d1)
        db.flush()
        disbursements = [d1]

    for disb in disbursements:
        if disb.status == "liberado":
            _create_disbursement_transactions(db, financing, disb)

    inst_models = _add_installments(db, financing, schedule_rows)

    # Sem dinheiro liberado não há dívida: as parcelas ficam como previsão até a 1ª liberação.
    if any(d.status == "liberado" for d in disbursements):
        _create_payables_for_financing(db, financing, inst_models)

    if uploaded_files:
        doc_category = (payload.get("doc_category") or DOC_CATEGORIES[0]).strip()
        doc_categories = payload.get("doc_categories") or []
        for pos, (filename, content_type, data) in enumerate(uploaded_files):
            if not data or len(data) > MAX_DOC_SIZE_BYTES:
                continue
            category = (str(doc_categories[pos]).strip() if pos < len(doc_categories) else "") or doc_category
            db.add(
                RuralFinancingDocument(
                    financing_id=financing.id,
                    filename=filename[:255],
                    content_type=(content_type or "application/octet-stream")[:120],
                    category=category[:120],
                    size_bytes=len(data),
                    file_data=data,
                    created_at=now,
                )
            )

    db.commit()
    return financing


def recalculate_future_financing_installments(
    db: Session,
    financing: RuralFinancing,
) -> dict[str, Any] | None:
    """Recalcula os juros reais das parcelas futuras em aberto após pagamento, estorno ou amortização extra.

    Atualiza simultaneamente `RuralFinancingInstallment` e o respectivo `FinanceTransactionInstallment`
    no Contas a Pagar.
    """
    installments = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.financing_id == financing.id)
        .order_by(RuralFinancingInstallment.sequence_number.asc())
        .all()
    )
    if not installments:
        return None

    first_released = (
        db.query(RuralFinancingDisbursement)
        .filter(
            RuralFinancingDisbursement.financing_id == financing.id,
            RuralFinancingDisbursement.status == "liberado",
            RuralFinancingDisbursement.released_date.isnot(None),
        )
        .order_by(RuralFinancingDisbursement.released_date.asc())
        .first()
    )
    base_date = first_released.released_date if first_released and first_released.released_date else financing.contract_date
    extra_paid = sum(
        _f(e.amount)
        for e in db.query(RuralFinancingExtraAmortization)
        .filter(RuralFinancingExtraAmortization.financing_id == financing.id)
        .all()
    )

    eff_rate = _f(financing.effective_rate_annual) or _f(financing.rate_annual)
    mode = (financing.interest_calc_mode or "integral").strip().lower()
    rem_principal = max(0.0, round2(_f(financing.principal) - extra_paid))
    if not financing.interest_during_grace and mode == "integral" and any(i.is_grace for i in installments):
        # Juros da carência foram somados ao capital das parcelas: o saldo devedor é a soma delas.
        rem_principal = round2(sum(_f(i.principal_amount) for i in installments))
    cursor_date = base_date
    last_grace_paid_date = base_date
    next_updated: dict[str, Any] | None = None

    for inst in installments:
        if inst.status == "pago":
            rem_principal = max(0.0, round2(rem_principal - _f(inst.principal_amount)))
            cursor_date = inst.paid_at or inst.due_date
            if inst.is_grace:
                last_grace_paid_date = cursor_date
            inst.recalculated = False
            continue

        if inst.is_grace:
            days, factor = mcr_pro_rata_factor(cursor_date, inst.due_date, eff_rate)
            inst.days_count = days
            inst.principal_amount = 0.0
            if financing.interest_during_grace:
                inst.interest_amount = round2(rem_principal * factor)
                inst.total_amount = inst.interest_amount
                inst.recalculated = True
                if next_updated is None:
                    next_updated = {"due_date": inst.due_date, "interest": inst.interest_amount, "days": days}
            else:
                inst.interest_amount = 0.0
                inst.total_amount = 0.0
                inst.recalculated = False
            cursor_date = inst.due_date
        elif mode == "proporcional":
            prop_base = last_grace_paid_date if financing.interest_during_grace else base_date
            prop_days, prop_factor = mcr_pro_rata_factor(prop_base, inst.due_date, eff_rate)
            inst.days_count = prop_days
            inst.interest_amount = round2(_f(inst.principal_amount) * prop_factor)
            inst.total_amount = round2(_f(inst.principal_amount) + _f(inst.interest_amount))
            inst.recalculated = True
            if next_updated is None:
                next_updated = {"due_date": inst.due_date, "interest": inst.interest_amount, "days": prop_days}
            rem_principal = max(0.0, round2(rem_principal - _f(inst.principal_amount)))
            cursor_date = inst.due_date
        else:
            days, factor = mcr_pro_rata_factor(cursor_date, inst.due_date, eff_rate)
            inst.days_count = days
            inst.interest_amount = round2(rem_principal * factor)
            inst.total_amount = round2(_f(inst.principal_amount) + _f(inst.interest_amount))
            inst.recalculated = True
            if next_updated is None:
                next_updated = {"due_date": inst.due_date, "interest": inst.interest_amount, "days": days}
            rem_principal = max(0.0, round2(rem_principal - _f(inst.principal_amount)))
            cursor_date = inst.due_date

        # Sincroniza o novo valor no Contas a Pagar
        if inst.finance_installment_id:
            fin_inst = (
                db.query(FinanceTransactionInstallment)
                .filter(FinanceTransactionInstallment.id == inst.finance_installment_id)
                .first()
            )
            if fin_inst and fin_inst.status != "pago":
                fin_inst.amount = round2(_f(inst.total_amount))

    # Atualiza valor total da FinanceTransaction mãe de Contas a Pagar
    if financing.payables_transaction_id:
        pay_tx = (
            db.query(FinanceTransaction)
            .filter(FinanceTransaction.id == financing.payables_transaction_id)
            .first()
        )
        if pay_tx:
            pay_tx.amount = round2(sum(_f(i.total_amount) for i in installments if _f(i.total_amount) > 0))

    financing.updated_at = app_now()
    db.flush()
    return next_updated


def _has_released_money(financing: RuralFinancing) -> bool:
    return any(d.status == "liberado" for d in financing.disbursements)


def _reschedule_from_first_release(db: Session, financing: RuralFinancing, released_date: date) -> None:
    """Refaz os juros a partir do dia em que o dinheiro caiu e lança as parcelas no Contas a Pagar.

    Cronograma digitado à mão (personalizado) mantém os valores informados pelo usuário.
    """
    installments = (
        db.query(RuralFinancingInstallment)
        .filter(RuralFinancingInstallment.financing_id == financing.id)
        .order_by(RuralFinancingInstallment.sequence_number.asc())
        .all()
    )
    untouched = not financing.extra_amortizations and not any(i.status == "pago" for i in installments)
    if untouched and financing.amortization != "personalizado":
        rows = generate_financing_schedule(
            principal=_f(financing.principal),
            rate_annual=_f(financing.effective_rate_annual) or _f(financing.rate_annual),
            frequency=financing.frequency,
            count=financing.capital_installments_count,
            first_due_date=financing.first_due_date,
            amortization=financing.amortization,
            base_date=released_date,
            interest_during_grace=financing.interest_during_grace,
            interest_calc_mode=financing.interest_calc_mode,
        )
        by_key = {(r["is_grace"], r["due_date"]): r for r in rows}
        for inst in installments:
            row = by_key.get((inst.is_grace, inst.due_date))
            inst.days_count = row["days_count"] if row else 0
            inst.principal_amount = row["principal_amount"] if row else 0.0
            inst.interest_amount = row["interest_amount"] if row else 0.0
            inst.total_amount = row["total_amount"] if row else 0.0
            inst.status = row["status"] if row else "sem_cobranca"
        financing.grace_months = compute_financing_terms(
            released_date, financing.first_due_date, financing.frequency, financing.capital_installments_count
        )["grace_months"]
        db.flush()

    if not financing.payables_transaction_id:
        _create_payables_for_financing(db, financing, installments)
        return

    # Contratos antigos já tinham as parcelas no Contas a Pagar antes da liberação: só atualiza os valores.
    for inst in installments:
        if inst.finance_installment_id and inst.status != "pago":
            fin_inst = db.get(FinanceTransactionInstallment, inst.finance_installment_id)
            if fin_inst and _f(inst.total_amount) > 0:
                fin_inst.amount = round2(_f(inst.total_amount))
            elif fin_inst:
                inst.finance_installment_id = None
                db.flush()
                db.delete(fin_inst)
    pay_tx = db.get(FinanceTransaction, financing.payables_transaction_id)
    if pay_tx:
        pay_tx.amount = round2(sum(_f(i.total_amount) for i in installments))


def confirm_disbursement_release(
    db: Session,
    financing: RuralFinancing,
    disbursement: RuralFinancingDisbursement,
    *,
    released_date: date,
    account_id: int,
) -> RuralFinancingDisbursement:
    if released_date < financing.contract_date:
        raise ValueError(
            f"A data do crédito não pode ser anterior à data do contrato ({financing.contract_date.strftime('%d/%m/%Y')})."
        )
    account = (
        db.query(FinanceAccount)
        .filter(FinanceAccount.id == account_id, FinanceAccount.farm_id == financing.farm_id)
        .first()
    )
    if not account:
        raise ValueError("Conta bancária inválida para a fazenda ativa.")

    # Trava a linha para que dois cliques seguidos não lancem o crédito em dobro
    db.refresh(disbursement, with_for_update=True)
    if disbursement.status == "liberado":
        raise ValueError("Esta liberação já foi confirmada. O dinheiro já está no Extrato.")
    is_first_release = not _has_released_money(financing)
    if is_first_release and released_date >= financing.first_due_date:
        raise ValueError(
            f"A data do crédito precisa ser antes do 1º vencimento ({financing.first_due_date.strftime('%d/%m/%Y')}). Confira a data."
        )

    disbursement.status = "liberado"
    disbursement.released_date = released_date
    disbursement.finance_account_id = account.id
    if not financing.finance_account_id:
        financing.finance_account_id = account.id
    _create_disbursement_transactions(db, financing, disbursement)
    if is_first_release:
        _reschedule_from_first_release(db, financing, released_date)
    financing.updated_at = app_now()
    db.commit()
    return disbursement


def settle_financing_installment(
    db: Session,
    financing: RuralFinancing,
    inst: RuralFinancingInstallment,
    *,
    paid_at: date,
    paid_amount: float | None = None,
    paid_account_id: int | None = None,
    payment_notes: str | None = None,
    accept_discount: bool = False,
) -> dict[str, Any] | None:
    if not _has_released_money(financing):
        raise ValueError("O dinheiro deste financiamento ainda não foi liberado. Confirme a liberação antes de dar baixa.")
    if inst.status == "pago":
        raise ValueError("Esta parcela já está paga.")
    if inst.status == "sem_cobranca" or (_f(inst.total_amount) <= 0 and inst.is_grace):
        raise ValueError("Período de carência sem cobrança não exige baixa.")

    due_amount = round2(_f(inst.total_amount))
    final_amount = due_amount if paid_amount is None else round2(paid_amount)
    if final_amount <= 0:
        raise ValueError("Informe o valor pago.")
    if final_amount < due_amount and not accept_discount:
        raise ValueError(
            "O valor pago é menor que o da parcela. Corrija o valor ou marque que o banco deu desconto."
        )
    if paid_account_id:
        account = (
            db.query(FinanceAccount)
            .filter(FinanceAccount.id == paid_account_id, FinanceAccount.farm_id == financing.farm_id)
            .first()
        )
        if not account:
            raise ValueError("Conta bancária inválida para a fazenda ativa.")
    inst.status = "pago"
    inst.paid_at = paid_at
    inst.total_amount = final_amount
    inst.paid_account_id = paid_account_id or financing.finance_account_id
    inst.payment_notes = (payment_notes or "").strip() or None

    if inst.finance_installment_id:
        fin_inst = (
            db.query(FinanceTransactionInstallment)
            .filter(FinanceTransactionInstallment.id == inst.finance_installment_id)
            .first()
        )
        if fin_inst:
            fin_inst.status = "pago"
            fin_inst.paid_at = paid_at
            fin_inst.amount = final_amount
            fin_inst.payment_notes = inst.payment_notes

    recalc = recalculate_future_financing_installments(db, financing)
    db.commit()
    return recalc


def revert_financing_installment(
    db: Session,
    financing: RuralFinancing,
    inst: RuralFinancingInstallment,
) -> dict[str, Any] | None:
    if inst.status != "pago":
        return None
    inst.status = "pendente"
    inst.paid_at = None
    inst.paid_account_id = None
    inst.payment_notes = None

    if inst.finance_installment_id:
        fin_inst = (
            db.query(FinanceTransactionInstallment)
            .filter(FinanceTransactionInstallment.id == inst.finance_installment_id)
            .first()
        )
        if fin_inst:
            fin_inst.status = "pendente"
            fin_inst.paid_at = None
            fin_inst.payment_notes = None

    recalc = recalculate_future_financing_installments(db, financing)
    db.commit()
    return recalc


def sync_financing_installment_from_payable(
    db: Session,
    finance_installment: FinanceTransactionInstallment,
) -> None:
    """Mantém Financiamento Rural sincronizado quando o usuário dá baixa ou estorna direto em Contas a Pagar."""
    f_inst = (
        db.query(RuralFinancingInstallment)
        .options(joinedload(RuralFinancingInstallment.financing))
        .filter(RuralFinancingInstallment.finance_installment_id == finance_installment.id)
        .first()
    )
    if not f_inst or not f_inst.financing:
        return

    is_paid = (finance_installment.status or "").strip().lower() == "pago"
    f_inst.status = "pago" if is_paid else "pendente"
    f_inst.paid_at = finance_installment.paid_at if is_paid else None
    f_inst.payment_notes = finance_installment.payment_notes if is_paid else None
    if is_paid:
        f_inst.total_amount = round2(_f(finance_installment.amount))
        f_inst.paid_account_id = (
            finance_installment.paid_account_id or finance_installment.transaction.finance_account_id
            if finance_installment.transaction
            else f_inst.financing.finance_account_id
        )
    else:
        f_inst.paid_account_id = None

    recalculate_future_financing_installments(db, f_inst.financing)
    db.commit()


def register_extra_amortization(
    db: Session,
    financing: RuralFinancing,
    *,
    payment_date: date,
    amount: float,
    account_id: int,
    notes: str | None = None,
) -> RuralFinancingExtraAmortization:
    amt = round2(amount)
    if amt <= 0:
        raise ValueError("Informe um valor maior que zero para amortização extraordinária.")
    if not _has_released_money(financing):
        raise ValueError("O dinheiro deste financiamento ainda não foi liberado. Confirme a liberação antes de amortizar.")
    open_principal = round2(
        sum(_f(i.principal_amount) for i in financing.installments if not i.is_grace and i.status != "pago")
    )
    if amt > open_principal:
        limit_fmt = f"{open_principal:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        raise ValueError(f"O valor passa do que falta do financiamento. O máximo é R$ {limit_fmt}, sem contar os juros.")
    account = (
        db.query(FinanceAccount)
        .filter(FinanceAccount.id == account_id, FinanceAccount.farm_id == financing.farm_id)
        .first()
    )
    if not account:
        raise ValueError("Conta bancária inválida para a fazenda ativa.")

    now = app_now()
    doc_ref = financing.contract_number or f"FIN-{financing.id}"
    tx = FinanceTransaction(
        farm_id=financing.farm_id,
        season_id=financing.season_id,
        finance_account_id=account.id,
        operation_type="despesa",
        launch_date=payment_date,
        amount=amt,
        category="Amortização Extraordinária",
        product_service=f"Amortização extra · {financing.title}"[:180],
        description=f"{financing.contract_bank_name} · {doc_ref} · Abatimento de principal",
        counterparty_name=financing.contract_bank_name,
        document_number=doc_ref,
        payment_method="Débito bancário",
        payment_condition="a_vista",
        installment_count=1,
        source=FINANCING_SOURCE_LABEL,
        created_at=now,
    )
    db.add(tx)
    db.flush()

    extra = RuralFinancingExtraAmortization(
        financing_id=financing.id,
        finance_account_id=account.id,
        finance_transaction_id=tx.id,
        payment_date=payment_date,
        amount=amt,
        notes=(notes or "").strip() or None,
        created_at=now,
    )
    db.add(extra)
    db.flush()

    # Abate principal das últimas parcelas de capital em aberto
    open_capital = (
        db.query(RuralFinancingInstallment)
        .filter(
            RuralFinancingInstallment.financing_id == financing.id,
            RuralFinancingInstallment.is_grace.is_(False),
            RuralFinancingInstallment.status != "pago",
        )
        .order_by(RuralFinancingInstallment.sequence_number.desc())
        .all()
    )
    rem = amt
    for inst in open_capital:
        if rem <= 0:
            break
        prin = round2(_f(inst.principal_amount))
        if rem >= prin:
            rem = round2(rem - prin)
            inst.principal_amount = 0.0
            inst.interest_amount = 0.0
            inst.total_amount = 0.0
            inst.status = "pago"
            inst.paid_at = payment_date
            inst.paid_account_id = account.id
            inst.payment_notes = "Quitada por amortização extraordinária"
            if inst.finance_installment_id:
                fin_inst = db.query(FinanceTransactionInstallment).filter(FinanceTransactionInstallment.id == inst.finance_installment_id).first()
                if fin_inst:
                    fin_inst.amount = 0.0
                    fin_inst.status = "pago"
                    fin_inst.paid_at = payment_date
                    fin_inst.payment_notes = inst.payment_notes
        else:
            inst.principal_amount = round2(prin - rem)
            rem = 0.0

    recalculate_future_financing_installments(db, financing)
    db.commit()
    return extra


def add_financing_documents(
    db: Session,
    financing: RuralFinancing,
    files: list[tuple[str, str, bytes]],
    category: str,
) -> int:
    now = app_now()
    cat = (category or DOC_CATEGORIES[0]).strip()[:120]
    added = 0
    for filename, content_type, data in files:
        if not data or len(data) > MAX_DOC_SIZE_BYTES:
            continue
        db.add(
            RuralFinancingDocument(
                financing_id=financing.id,
                filename=filename[:255],
                content_type=(content_type or "application/octet-stream")[:120],
                category=cat,
                size_bytes=len(data),
                file_data=data,
                created_at=now,
            )
        )
        added += 1
    if added:
        financing.updated_at = now
        db.commit()
    return added


def has_registered_payment(financing: RuralFinancing) -> bool:
    """Com pagamento registrado, valor, datas, juros e parcelas do contrato não podem mais mudar."""
    return bool(financing.extra_amortizations) or any(i.status == "pago" for i in financing.installments)


def has_extract_entries(financing: RuralFinancing) -> bool:
    """Dinheiro que entrou ou saiu por este contrato: excluir muda o saldo das contas."""
    return has_registered_payment(financing) or _has_released_money(financing)


MONEY_FIELDS = (
    "principal", "contract_date", "rate_annual", "indexer", "frequency", "installments_count",
    "first_due_date", "interest_during_grace", "interest_calc_mode", "amortization",
)


def _money_changed(financing: RuralFinancing, payload: dict[str, Any]) -> bool:
    current = {
        "principal": round2(_f(financing.principal)),
        "contract_date": financing.contract_date,
        "rate_annual": round(_f(financing.rate_annual), 4),
        "indexer": financing.indexer,
        "frequency": financing.frequency,
        "installments_count": financing.capital_installments_count,
        "first_due_date": financing.first_due_date,
        "interest_during_grace": bool(financing.interest_during_grace),
        "interest_calc_mode": financing.interest_calc_mode,
        "amortization": financing.amortization,
    }
    if any(payload[key] != current[key] for key in MONEY_FIELDS):
        return True
    custom = payload.get("custom_rows")
    if payload["amortization"] != "personalizado" or not custom:
        return False
    capital = [i for i in financing.installments if not i.is_grace]
    return len(custom) != len(capital) or any(
        (row.get("due_date") or inst.due_date) != inst.due_date
        or abs(round2(_f(row.get("amount"))) - round2(_f(inst.total_amount))) >= 0.01
        for row, inst in zip(custom, capital)
    )


def _apply_money_changes(db: Session, financing: RuralFinancing, payload: dict[str, Any]) -> None:
    principal = round2(_f(payload["principal"]))
    contract_date: date = payload["contract_date"]
    released = [d for d in financing.disbursements if d.status == "liberado"]
    pending = [d for d in financing.disbursements if d.status != "liberado"]
    first_release = min((d.released_date for d in released if d.released_date), default=None)
    last = (pending or released)[-1]
    if principal <= 0:
        raise ValueError("Digite o valor que está na cédula.")
    last_fees = _f(last.fee_proagro) + _f(last.fee_iof) + _f(last.fee_tac)
    committed = round2(_f(financing.principal) - _f(last.gross_amount) + last_fees)
    if principal <= committed:
        raise ValueError(
            f"O valor precisa ser maior que {_brl(committed)}, já comprometido com o que foi liberado e com taxas."
        )
    if first_release and contract_date > first_release:
        raise ValueError(
            f"A assinatura não pode ser depois do dia em que o dinheiro caiu ({first_release.strftime('%d/%m/%Y')})."
        )

    rate = round(max(0.0, _f(payload["rate_annual"])), 4)
    index_rate = round(_f(financing.indexer_rate_snapshot), 4)
    indexer = financing.indexer
    if payload["indexer"] != financing.indexer or contract_date != financing.contract_date:
        indexes = get_economic_indexes_for_date(db, contract_date, allow_remote=True)
        meta = next((i for i in indexes if i["id"].upper() == payload["indexer"].upper()), indexes[0])
        indexer, index_rate = meta["id"], round(float(meta["rate_annual"]), 4)
    eff_rate = effective_annual_rate(rate, index_rate)
    base_date = first_release or contract_date
    frequency = payload["frequency"]
    count = 1 if frequency == "unica" else max(1, min(120, int(payload["installments_count"] or 1)))
    args = {
        "frequency": frequency,
        "count": count,
        "first_due_date": payload["first_due_date"],
        "amortization": payload["amortization"],
        "base_date": base_date,
        "interest_during_grace": payload["interest_during_grace"],
        "interest_calc_mode": payload["interest_calc_mode"],
    }
    rows = generate_financing_schedule(
        principal=principal, rate_annual=eff_rate, custom_rows=payload.get("custom_rows"), **args
    )
    _check_schedule_input(principal=principal, eff_rate=eff_rate, rows=rows, **args)

    diff = round2(principal - _f(financing.principal))
    if diff:
        last.gross_amount = round2(_f(last.gross_amount) + diff)
        if last.status == "liberado" and last.credit_transaction_id:
            credit_tx = db.get(FinanceTransaction, last.credit_transaction_id)
            if credit_tx:
                credit_tx.amount = round2(_f(credit_tx.amount) + diff)
    for disb in pending:
        disb.scheduled_date = max(disb.scheduled_date, contract_date)

    financing.principal = principal
    financing.contract_date = contract_date
    financing.rate_annual = rate
    financing.indexer = indexer
    financing.indexer_rate_snapshot = index_rate
    financing.effective_rate_annual = eff_rate
    financing.frequency = frequency
    financing.capital_installments_count = count
    financing.first_due_date = payload["first_due_date"]
    financing.interest_during_grace = payload["interest_during_grace"]
    financing.interest_calc_mode = payload["interest_calc_mode"]
    financing.amortization = payload["amortization"]
    financing.grace_months = compute_financing_terms(
        base_date, payload["first_due_date"], frequency, count
    )["grace_months"]

    payables = financing.payables_transaction
    had_payables = payables is not None
    financing.payables_transaction_id = None
    for inst in list(financing.installments):
        inst.finance_installment_id = None
    db.flush()
    if payables is not None:
        db.delete(payables)
    for inst in list(financing.installments):
        db.delete(inst)
    db.flush()
    db.expire(financing, ["installments", "payables_transaction"])
    models = _add_installments(db, financing, rows)
    if released or had_payables:
        _create_payables_for_financing(db, financing, models)


def update_rural_financing(db: Session, financing: RuralFinancing, payload: dict[str, Any]) -> bool:
    """Altera o contrato. Valores, datas e parcelas só mudam enquanto não houver pagamento registrado.

    Trocar a conta vale para as próximas parcelas: o que já foi pago ou recebido continua na conta de origem.
    Retorna True quando valores ou parcelas foram refeitos.
    """
    account = (
        db.query(FinanceAccount)
        .filter(FinanceAccount.id == payload.get("finance_account_id"), FinanceAccount.farm_id == financing.farm_id)
        .first()
    )
    if not account:
        raise ValueError("Escolha uma conta desta fazenda.")
    # Trava o contrato para que um pagamento registrado ao mesmo tempo não seja perdido.
    db.query(RuralFinancing.id).filter(RuralFinancing.id == financing.id).with_for_update().first()
    db.expire(financing, ["installments", "extra_amortizations"])
    money = _money_changed(financing, payload)
    if money and has_registered_payment(financing):
        raise ValueError("Já existe pagamento registrado. O valor, as datas, os juros e as parcelas não podem mudar.")

    bank_meta = get_bank_meta(payload.get("contract_bank_code"))
    financing.title = ((payload.get("title") or "").strip() or auto_financing_title(payload["contract_date"]))[:200]
    financing.contract_bank_code = bank_meta["code"]
    financing.contract_bank_name = bank_meta["name"]
    for key in ("line_key", "line_name", "resource_origin", "purpose", "instrument"):
        if (payload.get(key) or "").strip():
            setattr(financing, key, payload[key].strip())
    for key in ("contract_number", "season_label", "guarantee_type", "guarantee_detail", "insurance_info"):
        setattr(financing, key, (payload.get(key) or "").strip() or None)

    if financing.finance_account_id != account.id:
        origin_id = financing.finance_account_id
        for inst in financing.installments:
            if inst.status == "pago" and not inst.paid_account_id:
                inst.paid_account_id = origin_id
        financing.finance_account_id = account.id
        if financing.payables_transaction:
            financing.payables_transaction.finance_account_id = account.id
        for disb in financing.disbursements:
            if disb.status != "liberado":
                disb.finance_account_id = account.id

    if money:
        _apply_money_changes(db, financing, payload)
    _sync_linked_transactions(db, financing)
    financing.updated_at = app_now()
    db.commit()
    return money


def _sync_linked_transactions(db: Session, financing: RuralFinancing) -> None:
    """Leva nome, banco e número do contrato para os lançamentos dele no Extrato e no Contas a pagar."""
    titles: dict[int, str] = {}
    if financing.payables_transaction_id:
        titles[financing.payables_transaction_id] = financing.title
    for d in financing.disbursements:
        if d.credit_transaction_id:
            prefix = "Liberação líquida" if d.fee_mode == "net" and (_f(d.fee_proagro) + _f(d.fee_iof) + _f(d.fee_tac)) > 0 else "Liberação de crédito"
            titles[d.credit_transaction_id] = f"{prefix} · {financing.title}"
        if d.fee_transaction_id:
            titles[d.fee_transaction_id] = f"Encargos na contratação · {financing.title}"
    for e in financing.extra_amortizations:
        if e.finance_transaction_id:
            titles[e.finance_transaction_id] = f"Amortização extra · {financing.title}"
    if not titles:
        return
    doc_ref = financing.contract_number or f"FIN-{financing.id}"
    for tx in db.query(FinanceTransaction).filter(FinanceTransaction.id.in_(titles)).all():
        tx.product_service = titles[tx.id][:180]
        tx.counterparty_name = financing.contract_bank_name
        tx.document_number = doc_ref
        if tx.id == financing.payables_transaction_id:
            tx.category = f"Financiamento Rural · {financing.purpose}"[:160]
            tx.description = (
                f"{financing.contract_bank_name} · {financing.line_name} · {doc_ref} ({freq_label(financing.frequency)})"
            )


def delete_rural_financing(db: Session, financing: RuralFinancing) -> None:
    """Exclui o financiamento e limpa todos os lançamentos vinculados no Extrato e Contas a Pagar."""
    tx_ids: set[int] = set()
    if financing.payables_transaction_id:
        tx_ids.add(financing.payables_transaction_id)
    for d in financing.disbursements:
        if d.credit_transaction_id:
            tx_ids.add(d.credit_transaction_id)
        if d.fee_transaction_id:
            tx_ids.add(d.fee_transaction_id)
    for e in financing.extra_amortizations:
        if e.finance_transaction_id:
            tx_ids.add(e.finance_transaction_id)

    db.delete(financing)
    db.flush()
    if tx_ids:
        for tx in db.query(FinanceTransaction).filter(FinanceTransaction.id.in_(tx_ids)).all():
            db.delete(tx)
    db.commit()
