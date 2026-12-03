"""Regras de Contas a pagar e receber: lançar, pagar, desfazer, excluir e repetir.

Cada função valida tudo antes de gravar e faz um único commit. Erros para o usuário são ValueError.
"""

from __future__ import annotations

import calendar
import json
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Iterable

from sqlalchemy import union_all
from sqlalchemy.orm import Session, joinedload

from app.core.timezone import app_now
from app.models import (
    CropSeason,
    EquipmentAsset,
    FinanceAccount,
    FinanceCreditCard,
    FinanceRecurrence,
    FinanceTransaction,
    FinanceTransactionAttachment,
    FinanceTransactionInstallment,
)

OWN_SOURCE = "Contas"
CARD_METHOD = "Cartão de crédito"
FINANCING_SOURCE = "financiamento rural"
WINDOW_MONTHS = 3
MAX_TIMES = 120
MAX_AMOUNT = 999_999_999_999.99
# Grafias antigas gravadas no banco → como aparecem hoje.
CATEGORY_FIXES = (("içao", "ição"), ("zaçao", "zação"), ("luçao", "lução"), ("Intenert", "Internet"), ("Recita", "Receita"))


def category_label(value: str | None) -> str:
    text = (value or "").strip()
    for old, new in CATEGORY_FIXES:
        text = text.replace(old, new)
    return text


def money(value: Any) -> float:
    return round(float(value or 0), 2)


def split_amount(total: float, times: int) -> list[float]:
    """Divide em centavos; a sobra entra nas primeiras parcelas e a soma fecha sempre."""
    cents = round(total * 100)
    base, extra = divmod(cents, times)
    return [(base + (1 if i < extra else 0)) / 100 for i in range(times)]


def add_months(base: date, months: int) -> date:
    index = base.year * 12 + base.month - 1 + months
    year, month = divmod(index, 12)
    return date(year, month + 1, min(base.day, calendar.monthrange(year, month + 1)[1]))


def _clamp(reference: date, day: int) -> date:
    return reference.replace(day=min(day, calendar.monthrange(reference.year, reference.month)[1]))


def card_due_date(card: FinanceCreditCard, bought_on: date, offset: int = 0) -> date:
    """Compra até o dia do fechamento entra na fatura que fecha; depois, na seguinte."""
    month = bought_on.replace(day=1)
    if bought_on > _clamp(month, card.closing_day):
        month = add_months(month, 1)
    closing = _clamp(month, card.closing_day)
    shift = 0 if card.due_day > closing.day else 1
    return _clamp(add_months(month, shift + offset), card.due_day)


def is_paid(installment: FinanceTransactionInstallment) -> bool:
    return (installment.status or "").strip().lower() == "pago"


def is_income(tx: FinanceTransaction) -> bool:
    return (tx.operation_type or "").strip().lower() == "receita"


def is_financing(tx: FinanceTransaction) -> bool:
    return (tx.source or "").strip().lower() == FINANCING_SOURCE


def is_own(tx: FinanceTransaction) -> bool:
    """Só o que nasceu em Contas é editado aqui; o resto muda na origem."""
    return (tx.source or OWN_SOURCE).strip().lower() == OWN_SOURCE.lower()


def orphan_ids(db: Session, txs: Iterable[FinanceTransaction]) -> set[int]:
    """Lançamentos de outro módulo cujo cadastro de origem não existe (mais). Só estes podem ser excluídos em Contas."""
    ids = {tx.id for tx in txs if not is_own(tx) and not is_financing(tx)}
    if not ids:
        return set()
    main = FinanceTransaction.__table__
    parts = {FinanceTransactionInstallment.__tablename__, FinanceTransactionAttachment.__tablename__}
    columns = [
        fk.parent
        for table in main.metadata.tables.values()
        if table.name not in parts
        for fk in table.foreign_keys
        if fk.column is main.c.id
    ]
    # Entrada do financiamento e venda do bem são guardadas sem chave estrangeira.
    columns += [EquipmentAsset.__table__.c.down_payment_transaction_id, EquipmentAsset.__table__.c.disposal_transaction_id]
    rows = db.execute(union_all(*(column.table.select().with_only_columns(column).where(column.in_(ids)) for column in columns)))
    return ids - {row[0] for row in rows}


def settles_later(tx: FinanceTransaction) -> bool:
    if (tx.payment_condition or "").strip().lower() == "a_prazo":
        return True
    return bool(tx.credit_card_id) and (tx.payment_method or "").strip().lower() == CARD_METHOD.lower()


@dataclass
class EntryData:
    kind: str  # out | in
    title: str
    amount: float
    category: str
    when: str  # due | paid | card
    launch_date: date | None
    first_date: date | None = None
    plan: str = "one"  # one | n | rep
    times: int = 1
    yearly: bool = False
    limited: bool = False
    account_id: int | None = None
    card_id: int | None = None
    method: str = "PIX"
    counterparty: str = ""
    document: str = ""
    notes: str = ""
    plot_id: int | None = None
    attachments: list[tuple[str, str, bytes]] = field(default_factory=list)


# ---------------------------------------------------------------- busca


def _account(db: Session, farm_id: int, account_id: int | None) -> FinanceAccount:
    account = (
        db.query(FinanceAccount).filter(FinanceAccount.id == account_id, FinanceAccount.farm_id == farm_id).first()
        if account_id
        else None
    )
    if not account:
        raise ValueError("Escolha uma conta desta fazenda.")
    return account


def _default_account(db: Session, farm_id: int) -> FinanceAccount:
    account = (
        db.query(FinanceAccount)
        .filter(FinanceAccount.farm_id == farm_id)
        .order_by(FinanceAccount.is_default.desc(), FinanceAccount.display_order, FinanceAccount.id)
        .first()
    )
    if not account:
        raise ValueError("Cadastre uma conta bancária antes de lançar.")
    return account


def _card(db: Session, farm_id: int, card_id: int | None, *, keep: int | None = None) -> FinanceCreditCard:
    card = (
        db.query(FinanceCreditCard)
        .filter(FinanceCreditCard.id == card_id, FinanceCreditCard.farm_id == farm_id)
        .first()
        if card_id
        else None
    )
    if not card:
        raise ValueError("Escolha um cartão desta fazenda.")
    if not card.is_active and card.id != keep:
        raise ValueError("Este cartão está desativado. Escolha outro.")
    return card


def get_entry(db: Session, farm_id: int, transaction_id: int) -> FinanceTransaction:
    tx = (
        db.query(FinanceTransaction)
        .filter(
            FinanceTransaction.id == transaction_id,
            FinanceTransaction.farm_id == farm_id,
            FinanceTransaction.is_reversed.is_(False),
        )
        .first()
    )
    if not tx:
        raise ValueError("Lançamento não encontrado nesta fazenda.")
    return tx


def family(db: Session, tx: FinanceTransaction) -> list[FinanceTransaction]:
    """Todas as cobranças da mesma recorrência, ou só o próprio lançamento."""
    if not tx.recurrence_id:
        return [tx]
    return (
        db.query(FinanceTransaction)
        .filter(FinanceTransaction.recurrence_id == tx.recurrence_id)
        .order_by(FinanceTransaction.recurrence_seq, FinanceTransaction.id)
        .all()
    )


def _lock_recurrence(db: Session, recurrence_id: int) -> FinanceRecurrence:
    return (
        db.query(FinanceRecurrence)
        .filter(FinanceRecurrence.id == recurrence_id)
        .populate_existing()
        .with_for_update()
        .one()
    )


# ---------------------------------------------------------------- lançar e editar


def _check(data: EntryData, categories: Iterable[str], today: date, *, locked: bool) -> None:
    if data.kind not in {"out", "in"}:
        raise ValueError("Escolha se é conta a pagar ou a receber.")
    if not data.title.strip():
        raise ValueError("Escreva o que é.")
    if len(data.title) > 180 or len(data.counterparty) > 180:
        raise ValueError("Use um nome com até 180 letras.")
    if len(data.document) > 120:
        raise ValueError("O número da nota ou boleto passou de 120 letras.")
    if category_label(data.category) not in {category_label(c) for c in categories}:
        raise ValueError("Escolha a categoria.")
    if locked:
        return
    if not 0 < data.amount <= MAX_AMOUNT:
        raise ValueError("Digite um valor maior que zero.")
    if data.when not in ({"due", "paid", "card"} if data.kind == "out" else {"due", "paid"}):
        raise ValueError("Escolha como foi o pagamento.")
    if data.plan not in {"one", "n", "rep"}:
        raise ValueError("Escolha quantas vezes.")
    open_ended = data.when != "paid" and data.plan == "rep" and not data.limited
    if data.when != "paid" and data.plan != "one" and not open_ended and not 2 <= data.times <= MAX_TIMES:
        raise ValueError(f"Use um número de 2 a {MAX_TIMES}.")
    if not data.launch_date:
        raise ValueError("Escolha o dia.")
    if not 2000 <= data.launch_date.year <= 2099 or (data.first_date and not 2000 <= data.first_date.year <= 2099):
        raise ValueError("Confira o ano da data.")
    if data.launch_date > today and data.when != "due" and not open_ended:
        raise ValueError("O dia não pode ser depois de hoje.")
    if open_ended and data.when == "card" and data.launch_date < today - timedelta(days=31):
        raise ValueError("Use a cobrança mais recente.")
    if data.when == "due":
        if not data.first_date:
            raise ValueError("Escolha quando vence.")
        if open_ended and data.first_date < today:
            raise ValueError("Use o próximo vencimento, de hoje em diante.")
        if not open_ended and data.first_date < data.launch_date:
            raise ValueError("O vencimento não pode ser antes da compra.")


def _season_for(db: Session, farm_id: int, day: date, preferred: int | None) -> int | None:
    seasons = (
        db.query(CropSeason)
        .filter(CropSeason.farm_id == farm_id, CropSeason.start_date <= day, CropSeason.end_date >= day)
        .all()
    )
    ids = [s.id for s in seasons]
    return preferred if preferred in ids or not ids else ids[0]


def _fill_common(tx: FinanceTransaction, data: EntryData, *, operational: bool) -> None:
    tx.operation_type = "despesa" if data.kind == "out" else "receita"
    tx.product_service = data.title.strip()
    tx.category = category_label(data.category)
    tx.counterparty_name = data.counterparty.strip() or None
    tx.document_number = data.document.strip() or None
    tx.notes = data.notes.strip() or None
    tx.plot_id = data.plot_id if operational and data.kind == "out" else None


def _new_installment(number: int, due: date, amount: float, **extra: Any) -> FinanceTransactionInstallment:
    return FinanceTransactionInstallment(
        installment_number=number, due_date=due, amount=amount, status="pendente", created_at=app_now(), **extra
    )


def _build_occurrence(
    rec: FinanceRecurrence, seq: int, template: FinanceTransaction, card: FinanceCreditCard | None, tx: FinanceTransaction
) -> FinanceTransaction:
    base = add_months(rec.first_date, (seq - 1) * rec.step_months)
    due = card_due_date(card, base) if card else base
    if tx is not template:
        for name in (
            "farm_id", "plot_id", "season_id", "finance_account_id", "credit_card_id", "operation_type", "category",
            "product_service", "counterparty_name", "document_number", "payment_method", "notes", "source", "description",
        ):
            setattr(tx, name, getattr(template, name))
        tx.document_number = None  # nota ou boleto é de uma cobrança só
        tx.created_at = app_now()
    tx.launch_date = base
    tx.amount = rec.current_amount
    tx.payment_condition = "a_vista" if card else "a_prazo"
    tx.installment_count = 1
    tx.installment_frequency = None if card else ("anual" if rec.step_months == 12 else "mensal")
    tx.first_installment_date = due
    tx.recurrence_id = rec.id
    tx.recurrence_seq = seq
    tx.installments = [_new_installment(1, due, rec.current_amount)]
    return tx


def _due_of(rec: FinanceRecurrence, seq: int, card: FinanceCreditCard | None) -> date:
    base = add_months(rec.first_date, (seq - 1) * rec.step_months)
    return card_due_date(card, base) if card else base


def _roll(
    db: Session, rec: FinanceRecurrence, txs: list[FinanceTransaction], today: date, *, resume: bool = False
) -> int:
    """Lança as cobranças que faltam até 3 meses à frente. O que já existe nunca é refeito."""
    if rec.is_ended or not txs:
        return 0
    template = max(txs, key=lambda t: t.recurrence_seq or 0)
    card = db.get(FinanceCreditCard, template.credit_card_id) if template.credit_card_id else None
    have = {t.recurrence_seq for t in txs}
    top, limit, created = max(have), add_months(today, WINDOW_MONTHS), 0
    ahead = any(i.due_date >= today for t in txs for i in t.installments)
    seq = 0 if resume else top
    for _ in range(1200):
        seq += 1
        if rec.total_count and seq > rec.total_count:
            break
        due = _due_of(rec, seq, card)
        if not rec.total_count and due > limit and ahead:
            break
        if seq in have or (resume and due < today):
            continue
        tx = FinanceTransaction()
        _build_occurrence(rec, seq, template, card, tx)
        if tx.plot_id:
            tx.season_id = _season_for(db, tx.farm_id, tx.launch_date, template.season_id)
        db.add(tx)
        txs.append(tx)
        created += 1
        ahead = ahead or due >= today
    return created


def roll_recurrences(db: Session, farm_id: int, today: date) -> int:
    """Chamada ao abrir as telas do Financeiro: mantém as próximas cobranças lançadas."""
    limit = add_months(today, WINDOW_MONTHS)
    created = 0
    for (rec_id,) in (
        db.query(FinanceRecurrence.id)
        .filter(
            FinanceRecurrence.farm_id == farm_id,
            FinanceRecurrence.is_ended.is_(False),
            FinanceRecurrence.total_count.is_(None),
        )
        .all()
    ):
        last = (
            db.query(FinanceTransaction)
            .filter(FinanceTransaction.recurrence_id == rec_id)
            .order_by(FinanceTransaction.recurrence_seq.desc())
            .first()
        )
        if last is None:
            continue
        rec = db.get(FinanceRecurrence, rec_id)
        if _due_of(rec, last.recurrence_seq + 1, last.credit_card) > limit and last.first_installment_date >= today:
            continue
        rec = _lock_recurrence(db, rec_id)
        db.expire(last)
        created += _roll(db, rec, family(db, last), today)
    if created:
        db.commit()
    else:
        db.rollback()
    return created


def _apply_schedule(db: Session, farm_id: int, tx: FinanceTransaction, data: EntryData, season_id: int | None, today: date) -> None:
    """Grava forma, datas e parcelas no lançamento (novo ou sem nenhum pagamento)."""
    on_card = data.when == "card"
    card = _card(db, farm_id, data.card_id, keep=tx.credit_card_id) if on_card else None
    if card:
        account_id = card.payment_account_id or _default_account(db, farm_id).id
    else:
        account_id = _account(db, farm_id, data.account_id).id
    tx.farm_id = farm_id
    tx.finance_account_id = account_id
    tx.credit_card_id = card.id if card else None
    tx.payment_method = CARD_METHOD if card else (data.method.strip() or "Outro")[:80]
    tx.launch_date = data.launch_date
    tx.recurrence_id = tx.recurrence_seq = None
    starts = data.first_date if data.plan == "rep" and data.when == "due" else data.launch_date
    tx.season_id = _season_for(db, farm_id, starts, season_id) if tx.plot_id else None
    tx.installments = []
    db.flush()
    if data.plan == "rep" and data.when != "paid":
        rec = FinanceRecurrence(
            farm_id=farm_id,
            step_months=12 if data.yearly else 1,
            start_date=data.launch_date,
            first_date=data.launch_date if card else data.first_date,
            total_count=data.times if data.limited else None,
            current_amount=data.amount,
            created_at=app_now(),
        )
        db.add(rec)
        db.flush()
        rec.amount_history = json.dumps([{"from": _due_of(rec, 1, card).isoformat(), "val": data.amount}])
        _build_occurrence(rec, 1, tx, card, tx)
        _roll(db, rec, [tx], today)
        return
    tx.amount = data.amount
    if data.when == "paid":
        tx.payment_condition, tx.installment_count = "a_vista", 1
        tx.installment_frequency, tx.first_installment_date = None, data.launch_date
        return
    times = data.times if data.plan == "n" else 1
    step = 12 if data.yearly and not card and times > 1 else 1
    dues = [
        card_due_date(card, data.launch_date, i) if card else add_months(data.first_date, i * step) for i in range(times)
    ]
    tx.payment_condition = "a_vista" if card and times == 1 else "a_prazo"
    tx.installment_count = times
    tx.installment_frequency = "anual" if step == 12 else "mensal"
    tx.first_installment_date = dues[0]
    tx.installments = [
        _new_installment(i + 1, due, value) for i, (due, value) in enumerate(zip(dues, split_amount(data.amount, times)))
    ]


def _add_attachments(db: Session, tx: FinanceTransaction, attachments: list[tuple[str, str, bytes]]) -> None:
    for filename, content_type, payload in attachments:
        db.add(
            FinanceTransactionAttachment(
                finance_transaction_id=tx.id, filename=filename, content_type=content_type, file_data=payload, created_at=app_now()
            )
        )


def create_entry(
    db: Session, farm_id: int, data: EntryData, *, categories: Iterable[str], operational: Iterable[str],
    season_id: int | None, today: date,
) -> FinanceTransaction:
    _check(data, categories, today, locked=False)
    tx = FinanceTransaction(farm_id=farm_id, source=OWN_SOURCE, created_at=app_now(), finance_account_id=0, launch_date=today, amount=0)
    _fill_common(tx, data, operational=category_label(data.category) in operational)
    with db.no_autoflush:
        # conta e cartão são conferidos antes de qualquer gravação
        if data.when == "card":
            card = _card(db, farm_id, data.card_id)
            tx.finance_account_id = card.payment_account_id or _default_account(db, farm_id).id
        else:
            tx.finance_account_id = _account(db, farm_id, data.account_id).id
    db.add(tx)
    _apply_schedule(db, farm_id, tx, data, season_id, today)
    db.flush()
    _add_attachments(db, tx, data.attachments)
    db.commit()
    return tx


def _has_payment(tx: FinanceTransaction) -> bool:
    return not settles_later(tx) or any(is_paid(i) for i in tx.installments)


def update_entry(
    db: Session, farm_id: int, transaction_id: int, data: EntryData, *, categories: Iterable[str],
    operational: Iterable[str], season_id: int | None, today: date, remove_attachments: Iterable[int] = (),
) -> FinanceTransaction:
    tx = get_entry(db, farm_id, transaction_id)
    if not is_own(tx):
        raise ValueError("Este lançamento veio de outro módulo. Mude por lá.")
    if tx.recurrence_id:
        _lock_recurrence(db, tx.recurrence_id)
    txs = family(db, tx)
    locked = any(_has_payment(t) for t in txs)
    if locked and data.kind != ("in" if is_income(tx) else "out"):
        raise ValueError("Já tem pagamento registrado. Desfaça o pagamento antes de mudar o tipo.")
    _check(data, categories, today, locked=locked)
    operational_category = category_label(data.category) in operational
    removed = set(remove_attachments)
    for item in txs:
        for attachment in list(item.attachments):
            if attachment.id in removed:
                db.delete(attachment)
    anchor = txs[0]
    if locked:
        doc = data.document.strip() or None
        for item in txs:
            had_plot = item.plot_id
            own_doc = item.document_number
            _fill_common(item, data, operational=operational_category)
            if len(txs) > 1 and item is not anchor:
                item.document_number = own_doc
            if item.plot_id != had_plot:
                item.season_id = _season_for(db, farm_id, item.launch_date, season_id) if item.plot_id else None
        anchor.document_number = doc
    else:
        old = tx.recurrence_id
        _fill_common(anchor, data, operational=operational_category)
        for item in txs[1:]:
            for attachment in list(item.attachments):
                attachment.transaction = anchor
            db.flush()
            db.expire(item, ["attachments"])
            db.delete(item)
        anchor.recurrence_id = anchor.recurrence_seq = None
        db.flush()
        if old:
            db.query(FinanceRecurrence).filter(FinanceRecurrence.id == old).delete(synchronize_session=False)
        _apply_schedule(db, farm_id, anchor, data, season_id, today)
    db.flush()
    _add_attachments(db, anchor, data.attachments)
    db.commit()
    return anchor


def delete_entry(db: Session, farm_id: int, transaction_id: int, *, aware: bool = False) -> None:
    tx = get_entry(db, farm_id, transaction_id)
    if not is_own(tx) and not orphan_ids(db, [tx]):
        raise ValueError("Este lançamento veio de outro módulo. Exclua por lá.")
    rec_id = tx.recurrence_id
    if rec_id:
        _lock_recurrence(db, rec_id)
    txs = family(db, tx)
    if any(_has_payment(t) for t in txs) and not aware:
        raise ValueError("Este lançamento já tem pagamento. Confirme que está ciente para excluir.")
    for item in txs:
        db.delete(item)
    db.flush()
    if rec_id:
        db.query(FinanceRecurrence).filter(FinanceRecurrence.id == rec_id).delete(synchronize_session=False)
    db.commit()


# ---------------------------------------------------------------- pagar e desfazer


def _materialize(db: Session, farm_id: int, transaction_id: int) -> FinanceTransactionInstallment:
    """Lançamento a prazo antigo sem parcela gravada: cria a parcela única que faltava."""
    tx = get_entry(db, farm_id, transaction_id)
    if not settles_later(tx) or tx.installments:
        raise ValueError("Esta conta já foi paga. Atualize a página.")
    installment = _new_installment(1, tx.first_installment_date or tx.launch_date, money(tx.amount))
    tx.installments.append(installment)
    db.flush()
    return installment


def _open_installments(db: Session, farm_id: int, ids: list[int]) -> list[FinanceTransactionInstallment]:
    if not ids or len(ids) > 500:
        raise ValueError("Escolha o que vai ser pago.")
    created = [_materialize(db, farm_id, -i).id for i in ids if i < 0]
    wanted = sorted({i for i in ids if i > 0} | set(created))
    rows = (
        db.query(FinanceTransactionInstallment)
        .filter(FinanceTransactionInstallment.id.in_(wanted))
        .order_by(FinanceTransactionInstallment.id)
        .populate_existing()
        .with_for_update()
        .all()
    )
    if len(rows) != len(wanted) or any(r.transaction is None or r.transaction.farm_id != farm_id for r in rows):
        raise ValueError("Uma das contas não foi encontrada nesta fazenda. Atualize a página.")
    if any(r.transaction.is_reversed for r in rows):
        raise ValueError("Esta despesa foi cancelada na origem e não pode ser paga.")
    if any(is_paid(r) for r in rows):
        raise ValueError("Uma destas contas já foi paga. Atualize a página e confira.")
    return rows


def _refresh_total(tx: FinanceTransaction) -> None:
    tx.amount = round(sum(money(i.amount) for i in tx.installments), 2)


def _set_value(rec: FinanceRecurrence, txs: list[FinanceTransaction], due: date, value: float) -> None:
    """Novo valor a partir de um vencimento. O que já foi pago não muda."""
    history = json.loads(rec.amount_history or "[]") or [{"from": due.isoformat(), "val": money(rec.current_amount)}]
    for tx in txs:
        for inst in tx.installments:
            if not is_paid(inst) and not inst.is_remainder and inst.due_date >= due:
                inst.amount, inst.has_own_amount = value, False
        _refresh_total(tx)
    rec.amount_history = json.dumps([h for h in history if h["from"] < due.isoformat()] + [{"from": due.isoformat(), "val": value}])
    rec.current_amount = value


def pay(
    db: Session, farm_id: int, ids: list[int], *, paid_on: date | None, account_id: int | None, amount: float,
    expected: float, reason: str = "", notes: str = "", today: date,
) -> list[FinanceTransactionInstallment]:
    """Registra o pagamento ou recebimento. `expected` é o total que a pessoa viu na tela."""
    if not paid_on or paid_on > today:
        raise ValueError("Escolha um dia até hoje.")
    if paid_on.year < 2000:
        raise ValueError("Confira o ano da data.")
    rows = _open_installments(db, farm_id, ids)
    account = _account(db, farm_id, account_id)
    if len({is_income(r.transaction) for r in rows}) > 1:
        raise ValueError("Registre o que paga e o que recebe em separado.")
    total = round(sum(money(r.amount) for r in rows), 2)
    if abs(total - money(expected)) >= 0.005:
        raise ValueError("O valor mudou enquanto a tela estava aberta. Atualize a página e confira.")
    first, tx = rows[0], rows[0].transaction
    adjustable = len(rows) == 1 and not tx.credit_card_id and not is_financing(tx)
    value = round(amount, 2) if adjustable else total
    if not 0 < value <= MAX_AMOUNT:
        raise ValueError("Digite o valor.")
    rec = None
    if value != total:
        options = {"disc", "part"} if value < total else {"", "jur"}
        if tx.recurrence_id and not first.is_remainder:
            options = {"new", "disc", "part"} if value < total else {"new", "jur"}
        if reason not in options:
            raise ValueError("Diga por que foi menos." if value < total else "Diga por que foi mais.")
        if reason == "new":
            rec = _lock_recurrence(db, tx.recurrence_id)
            _set_value(rec, family(db, tx), first.due_date, value)
        elif reason == "part":
            tx.installments.append(
                _new_installment(first.installment_number, first.due_date, round(total - value, 2), is_remainder=True)
            )
            first.amount = value
    for row in rows:
        row.status = "pago"
        row.paid_at = paid_on
        row.paid_account_id = account.id
        row.paid_amount = value if len(rows) == 1 else money(row.amount)
        row.payment_notes = notes.strip() or None
    db.flush()
    _sync_financings(db, rows)
    db.commit()
    return rows


def _sync_financings(db: Session, rows: list[FinanceTransactionInstallment]) -> None:
    linked = [r for r in rows if is_financing(r.transaction)]
    if linked:
        from app.services.rural_financing_service import sync_financing_installment_from_payable

        for row in linked:
            sync_financing_installment_from_payable(db, row)


def _reopen(row: FinanceTransactionInstallment) -> None:
    row.status = "pendente"
    row.paid_at = None
    row.payment_notes = None


def undo(db: Session, farm_id: int, installment_id: int) -> FinanceTransaction:
    """Desfaz um pagamento. Id negativo = lançamento à vista, que passa a ficar em aberto."""
    if installment_id < 0:
        tx = get_entry(db, farm_id, -installment_id)
        if settles_later(tx):
            raise ValueError("Esta conta já está em aberto. Atualize a página.")
        if not is_own(tx):
            raise ValueError("Este pagamento veio de outro módulo. Desfaça por lá.")
        tx.payment_condition, tx.installment_count, tx.installment_frequency = "a_prazo", 1, "mensal"
        tx.first_installment_date = tx.launch_date
        tx.installments = [_new_installment(1, tx.launch_date, money(tx.amount))]
        db.commit()
        return tx
    row = (
        db.query(FinanceTransactionInstallment)
        .filter(FinanceTransactionInstallment.id == installment_id)
        .populate_existing()
        .with_for_update()
        .first()
    )
    if not row or not row.transaction or row.transaction.farm_id != farm_id:
        raise ValueError("Pagamento não encontrado nesta fazenda.")
    if not is_paid(row):
        raise ValueError("Este pagamento já foi desfeito. Atualize a página.")
    _reopen(row)
    db.flush()
    _sync_financings(db, [row])
    db.commit()
    return row.transaction


def undo_invoice(db: Session, farm_id: int, card_id: int, due: date | None) -> int:
    card = _card(db, farm_id, card_id, keep=card_id)
    rows = (
        db.query(FinanceTransactionInstallment)
        .join(FinanceTransactionInstallment.transaction)
        .options(joinedload(FinanceTransactionInstallment.transaction, innerjoin=True))
        .filter(
            FinanceTransaction.credit_card_id == card.id,
            FinanceTransaction.farm_id == farm_id,
            FinanceTransaction.is_reversed.is_(False),
            FinanceTransactionInstallment.due_date == due,
            FinanceTransactionInstallment.status == "pago",
        )
        .populate_existing()
        .with_for_update(of=FinanceTransactionInstallment)
        .all()
    )
    if not rows:
        raise ValueError("Esta fatura não tem pagamento para desfazer. Atualize a página.")
    for row in rows:
        _reopen(row)
    db.commit()
    return len(rows)


# ---------------------------------------------------------------- recorrência


def _recurrence_of(db: Session, farm_id: int, transaction_id: int) -> tuple[FinanceRecurrence, list[FinanceTransaction]]:
    tx = get_entry(db, farm_id, transaction_id)
    if not tx.recurrence_id:
        raise ValueError("Este lançamento não se repete.")
    rec = _lock_recurrence(db, tx.recurrence_id)
    return rec, family(db, tx)


def change_amount(db: Session, farm_id: int, transaction_id: int, installment_id: int, value: float, *, only_this: bool) -> None:
    rec, txs = _recurrence_of(db, farm_id, transaction_id)
    if not 0 < value <= MAX_AMOUNT:
        raise ValueError("Digite o valor.")
    row = next((i for t in txs for i in t.installments if i.id == installment_id), None)
    if not row or is_paid(row) or row.is_remainder:
        raise ValueError("Escolha a partir de quando.")
    if only_this:
        row.amount, row.has_own_amount = value, True
        _refresh_total(row.transaction)
    else:
        _set_value(rec, txs, row.due_date, value)
    db.commit()


def end_recurrence(db: Session, farm_id: int, transaction_id: int, last_id: int, today: date) -> None:
    """Encerra: tira as próximas cobranças; o que foi pago e o que está atrasado fica."""
    rec, txs = _recurrence_of(db, farm_id, transaction_id)
    if rec.is_ended:
        raise ValueError("Esta recorrência já foi encerrada.")
    last = next((i for t in txs for i in t.installments if i.id == last_id), None)
    if last_id and not last:
        raise ValueError("Escolha a última cobrança.")
    until = last.due_date if last else None

    def keeps(tx: FinanceTransaction) -> bool:
        return any(is_paid(i) or i.due_date < today or (until and i.due_date <= until) for i in tx.installments)

    kept = [t for t in txs if keeps(t)]
    if not kept:
        raise ValueError("Ainda não teve nenhuma cobrança. Use Excluir.")
    anchor = kept[0]
    for tx in txs:
        if tx in kept:
            continue
        for attachment in list(tx.attachments):
            attachment.transaction = anchor
        db.flush()
        db.expire(tx, ["attachments"])
        db.delete(tx)
    rec.is_ended = True
    db.commit()


def resume_recurrence(db: Session, farm_id: int, transaction_id: int, today: date) -> None:
    """Retoma daqui para a frente: o tempo parado não vira conta atrasada."""
    rec, txs = _recurrence_of(db, farm_id, transaction_id)
    if not rec.is_ended or rec.total_count:
        raise ValueError("Esta recorrência não está encerrada.")
    rec.is_ended = False
    _roll(db, rec, txs, today, resume=True)
    db.commit()
