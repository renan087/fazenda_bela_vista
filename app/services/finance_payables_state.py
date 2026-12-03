"""Dados da tela de Contas a pagar e receber: contas, cartões e lançamentos no formato que a página usa."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

from sqlalchemy.orm import Session, joinedload, selectinload

from app.models import (
    FinanceAccount,
    FinanceCreditCard,
    FinanceTransaction,
    FinanceTransactionAttachment,
    FinanceTransactionInstallment,
)
from app.services.finance_overview import (
    compute_finance_account_card_balances,
    installment_settlement_account_id,
    installment_settlement_amount,
)
from app.services.finance_payables import category_label, is_financing, is_income, is_own, is_paid, money, orphan_ids, settles_later

SOURCE_LABELS = {
    "insumos": "Compra de insumos",
    "suprimentos": "Suprimentos",
    "patrimônio": "Patrimônio",
    "patrimonio": "Patrimônio",
    "manutenção de patrimônio": "Manutenções",
    "manutencao de patrimonio": "Manutenções",
    "comercialização": "Vendas",
    "comercializacao": "Vendas",
    "financiamento rural": "Financiamentos rurais",
    "operações agrícolas": "Serviços no campo",
    "operacoes agricolas": "Serviços no campo",
}


def source_label(tx: FinanceTransaction) -> str:
    """Vazio = lançado aqui."""
    if is_own(tx):
        return ""
    raw = (tx.source or "").strip()
    return SOURCE_LABELS.get(raw.lower(), raw or "Outro módulo")


def _paid(day: date, account_id: int, value: float, agreed: float, notes: str | None) -> dict[str, Any]:
    return {"date": day.isoformat(), "acc": account_id, "val": value, "dif": round(value - agreed, 2), "obs": notes or ""}


def _rows(tx: FinanceTransaction) -> list[dict[str, Any]]:
    amount = round(abs(money(tx.amount)), 2)
    if not settles_later(tx):
        day = tx.launch_date.isoformat()
        return [{"id": -tx.id, "n": 1, "of": 1, "due": day, "val": amount, "paid": _paid(tx.launch_date, tx.finance_account_id, amount, amount, "")}]
    if not tx.installments:
        due = tx.first_installment_date or tx.launch_date
        return [{"id": -tx.id, "n": 1, "of": 1, "due": due.isoformat(), "val": amount, "paid": None}]
    of = sum(1 for i in tx.installments if not i.is_remainder)
    rows = []
    for inst in sorted(tx.installments, key=lambda i: (i.due_date, i.installment_number, i.is_remainder, i.id)):
        value = round(abs(money(inst.amount)), 2)
        row: dict[str, Any] = {
            "id": inst.id, "n": inst.installment_number, "of": of, "due": inst.due_date.isoformat(), "val": value, "paid": None,
        }
        if is_paid(inst):
            row["paid"] = _paid(
                inst.paid_at or inst.due_date,
                installment_settlement_account_id(tx, inst) or tx.finance_account_id,
                installment_settlement_amount(inst),
                value,
                inst.payment_notes,
            )
        if inst.is_remainder:
            row["rest"] = True
        if inst.has_own_amount:
            row["own"] = True
        rows.append(row)
    return rows


def _entry(txs: list[FinanceTransaction], orphans: set[int]) -> dict[str, Any]:
    """Um lançamento da tela. Conta que se repete junta todas as cobranças em um só."""
    txs = sorted(txs, key=lambda t: (t.recurrence_seq or 0, t.id))
    first, last, rec = txs[0], txs[-1], txs[0].recurrence
    data: dict[str, Any] = {
        "id": first.id,
        "ids": [t.id for t in txs],
        "kind": "in" if is_income(first) else "out",
        "title": first.product_service,
        "cat": category_label(first.category),
        "who": first.counterparty_name or "",
        "src": source_label(first),
        "acc": last.finance_account_id,
        "method": last.payment_method or "Não informada",
        "date": first.launch_date.isoformat(),
        "card": last.credit_card_id or 0,
        "doc": first.document_number or "",
        "plot": first.plot_id or 0,
        "sector": first.plot.name if first.plot else "",
        "note": first.notes or "",
        "files": [{"id": a.id, "n": a.filename} for t in txs for a in sorted(t.attachments, key=lambda a: a.id)],
        "fix": is_financing(first),
    }
    if first.id in orphans:
        data["lost"] = True
    if not rec:
        data["rows"] = _rows(first)
        return data
    rows = []
    for tx in txs:
        for row in _rows(tx):
            row["n"] = tx.recurrence_seq
            row["of"] = 0 if rec.total_count is None else (len(txs) if rec.is_ended else rec.total_count)
            rows.append(row)
    data.update(
        rows=sorted(rows, key=lambda r: (r["due"], r["n"])),
        date=rec.start_date.isoformat(),
        st=rec.step_months,
        cur=money(rec.current_amount),
        hist=json.loads(rec.amount_history or "[]"),
    )
    if rec.total_count is None:
        data["rec"] = {"st": rec.step_months, "first": rec.first_date.isoformat(), "end": bool(rec.is_ended)}
    else:
        data.update(rep=True, ended=bool(rec.is_ended))
    return data


def load_transactions(db: Session, farm_id: int) -> list[FinanceTransaction]:
    return (
        db.query(FinanceTransaction)
        .options(
            joinedload(FinanceTransaction.plot),
            joinedload(FinanceTransaction.recurrence),
            selectinload(FinanceTransaction.attachments).load_only(
                FinanceTransactionAttachment.id,
                FinanceTransactionAttachment.finance_transaction_id,
                FinanceTransactionAttachment.filename,
            ),
            selectinload(FinanceTransaction.installments).joinedload(
                FinanceTransactionInstallment.rural_financing_installment
            ),
        )
        .filter(FinanceTransaction.farm_id == farm_id, FinanceTransaction.is_reversed.is_(False))
        .order_by(FinanceTransaction.launch_date, FinanceTransaction.id)
        .all()
    )


def build_payables_state(db: Session, farm_id: int, builtin_banks: set[str]) -> dict[str, Any]:
    db.expire_all()
    accounts = (
        db.query(FinanceAccount)
        .filter(FinanceAccount.farm_id == farm_id)
        .order_by(FinanceAccount.display_order, FinanceAccount.id)
        .all()
    )
    cards = (
        db.query(FinanceCreditCard)
        .filter(FinanceCreditCard.farm_id == farm_id)
        .order_by(FinanceCreditCard.display_order, FinanceCreditCard.id)
        .all()
    )
    transactions = load_transactions(db, farm_id)
    orphans = orphan_ids(db, transactions)
    balances, _ = compute_finance_account_card_balances(accounts, transactions)
    groups: dict[Any, list[FinanceTransaction]] = {}
    for tx in transactions:
        groups.setdefault(("r", tx.recurrence_id) if tx.recurrence_id else tx.id, []).append(tx)
    return {
        "accs": [
            {
                "id": a.id,
                "name": a.account_name,
                "bank": a.bank_code if a.bank_code in builtin_banks else "x",
                "bn": "" if a.bank_code in builtin_banks else a.bank_name,
                "bc": "" if a.bank_code in builtin_banks else a.bank_code,
                "ag": a.branch_number or "",
                "num": a.account_number or "",
                "bal": round(balances.get(a.id, 0.0), 2),
                "def": bool(a.is_default),
                "ini": money(a.initial_balance),
                "iniD": a.initial_balance_date.isoformat(),
            }
            for a in accounts
        ],
        "cards": [
            {
                "id": c.id,
                "name": c.card_name,
                "issuer": c.issuer,
                "brand": c.brand or "",
                "acc": c.payment_account_id or 0,
                "close": c.closing_day,
                "due": c.due_day,
                "limit": money(c.credit_limit),
                "def": bool(c.is_default),
                "act": bool(c.is_active),
                "notes": c.notes or "",
            }
            for c in cards
        ],
        "tx": [_entry(group, orphans) for group in groups.values()],
    }
