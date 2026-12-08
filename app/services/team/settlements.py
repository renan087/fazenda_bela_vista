"""Acerto do período: junta os dias ainda não acertados, abate vales e cria o lançamento no Financeiro.

Sem duplicidade:
- cada apontamento entra em um acerto só (settlement_id, travado com FOR UPDATE);
- o lançamento do acerto tem origem "Equipe e diárias" e fica fora da soma de custos (o custo já
  veio do apontamento);
- para o fixo, quando o período cobre o mês inteiro, a diferença entre o salário e o custo do dia
  apropriado vira um ajuste em "Geral da fazenda": custo total = salário, uma vez só.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass, field
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models import FinanceTransaction, FinanceTransactionInstallment
from app.models.team import LaborAllocation, LaborEntry, LaborSettlement, LaborSettlementItem, TeamWorker
from app.services import finance_payables
from app.services.team import FINANCE_SOURCE, LABOR_CATEGORY
from app.services.team.access import TeamAccess, money_or_none, require
from app.services.team.entries import _farm, season_for
from app.services.team.ledger import advances_open

MAX_DAYS = 370


@dataclass
class ItemPreview:
    worker: TeamWorker
    entry_ids: list[int]
    days: float
    worked: float
    fixed_adjustment: float
    advances_open: float
    deducted: float

    @property
    def gross(self) -> float:
        return round(self.worked + self.fixed_adjustment, 2)

    @property
    def net(self) -> float:
        return round(self.gross - self.deducted, 2)

    @property
    def debt_after(self) -> float:
        return round(self.advances_open - self.deducted, 2)


@dataclass
class SettlementPreview:
    farm_id: int
    start: date
    end: date
    items: list[ItemPreview] = field(default_factory=list)

    @property
    def total_net(self) -> float:
        return round(sum(i.net for i in self.items), 2)

    def as_dict(self, access: TeamAccess) -> dict:
        m = lambda v: money_or_none(access, v)  # noqa: E731
        return {
            "start": self.start.isoformat(), "end": self.end.isoformat(), "total_net": m(self.total_net),
            "items": [
                {
                    "worker_id": i.worker.id, "name": i.worker.display_name, "days": i.days, "worked": m(i.worked),
                    "fixed_adjustment": m(i.fixed_adjustment), "advances_open": m(i.advances_open), "deducted": m(i.deducted),
                    "net": m(i.net), "debt_after": m(i.debt_after),
                }
                for i in self.items
            ],
        }


def _full_months(start: date, end: date) -> list[tuple[int, int]]:
    months, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        first, last = date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])
        if start <= first and last <= end:
            months.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def _fixed_adjustment(db: Session, worker: TeamWorker, farm_id: int, start: date, end: date, entries: list[LaborEntry]) -> float:
    if worker.kind != "fixo" or not worker.monthly_salary:
        return 0.0
    months = _full_months(start, end)
    if not months:
        return 0.0
    applied = 0.0
    for e in entries:
        if e.kind == "fixo" and (e.work_date.year, e.work_date.month) in months:
            applied += float(e.amount)
    return round(float(worker.monthly_salary) * len(months) - applied, 2)


def preview(
    db: Session, access: TeamAccess, *, organization_id: int, farm_id: int, start: date, end: date,
    worker_ids: list[int] | None = None, deductions: dict[int, float] | None = None, lock: bool = False,
) -> SettlementPreview:
    require(access, "settle")
    _farm(db, organization_id, farm_id)
    if not start or not end or end < start:
        raise ValueError("Escolha o período do acerto.")
    if (end - start).days > MAX_DAYS:
        raise ValueError("Use um período de até um ano.")
    q = db.query(LaborEntry).filter(
        LaborEntry.organization_id == organization_id, LaborEntry.farm_id == farm_id, LaborEntry.status == "apontado",
        LaborEntry.settlement_id.is_(None), LaborEntry.work_date >= start, LaborEntry.work_date <= end,
    )
    if worker_ids:
        q = q.filter(LaborEntry.worker_id.in_(worker_ids))
    if lock:
        q = q.with_for_update()
    entries = q.order_by(LaborEntry.work_date, LaborEntry.id).all()
    by_worker: dict[int, list[LaborEntry]] = {}
    for e in entries:
        by_worker.setdefault(e.worker_id, []).append(e)
    out = SettlementPreview(farm_id, start, end)
    deductions = deductions or {}
    for wid, rows in by_worker.items():
        worker = db.get(TeamWorker, wid)
        worked = round(sum(float(e.amount) for e in rows), 2)
        days = round(sum(float(e.quantity) for e in rows if e.kind in {"diaria", "meia", "fixo"}), 2)
        adj = _fixed_adjustment(db, worker, farm_id, start, end, rows)
        open_adv = max(0.0, advances_open(db, organization_id, wid))
        gross = round(worked + adj, 2)
        limit = round(min(open_adv, max(gross, 0.0)), 2)
        wanted = deductions.get(wid)
        if wanted is None:
            deducted = limit  # padrão: abate tudo o que der
        else:
            deducted = round(float(wanted), 2)
            if deducted < 0 or deducted > limit + 0.005:
                raise ValueError(f"Para {worker.display_name}, abata de R$ 0,00 até o que ele tem a receber neste acerto.")
        out.items.append(ItemPreview(worker, [e.id for e in rows], days, worked, adj, open_adv, deducted))
    out.items.sort(key=lambda i: i.worker.name.lower())
    return out


def confirm(
    db: Session, access: TeamAccess, *, organization_id: int, farm_id: int, start: date, end: date, today: date,
    expected_total: float, payment_when: str = "due", due_date: date | None = None, account_id: int | None = None,
    worker_ids: list[int] | None = None, deductions: dict[int, float] | None = None, notes: str = "",
    user_id: int | None = None,
) -> LaborSettlement:
    require(access, "settle")
    if payment_when not in {"paid", "due"}:
        raise ValueError("Escolha se paga agora ou fica em Contas a pagar.")
    if payment_when == "paid":
        require(access, "pay")
    elif not due_date:
        raise ValueError("Escolha quando vence o pagamento.")
    pv = preview(
        db, access, organization_id=organization_id, farm_id=farm_id, start=start, end=end,
        worker_ids=worker_ids, deductions=deductions, lock=True,
    )
    if not pv.items:
        raise ValueError("Não há dias para acertar neste período.")
    if abs(pv.total_net - float(expected_total)) >= 0.005:
        raise ValueError("Os valores mudaram enquanto a tela estava aberta. Confira de novo.")
    account = finance_payables._account(db, farm_id, account_id) if account_id else finance_payables._default_account(db, farm_id)
    now = app_now()
    settlement = LaborSettlement(
        organization_id=organization_id, farm_id=farm_id, period_start=start, period_end=end, status="confirmado",
        payment_when=payment_when, due_date=due_date if payment_when == "due" else None, finance_account_id=account.id,
        total_net=pv.total_net, notes=(notes or "").strip() or None, created_by_user_id=user_id, created_at=now,
    )
    db.add(settlement)
    db.flush()
    label = f"{start:%d/%m}" + (f" a {end:%d/%m/%Y}" if end != start else f"/{start:%Y}")
    for it in pv.items:
        tx_id = None
        if it.net > 0:
            tx = FinanceTransaction(
                farm_id=farm_id, finance_account_id=account.id, operation_type="despesa",
                launch_date=min(end, today), amount=it.net, category=LABOR_CATEGORY,
                product_service=f"Acerto {label} · {it.worker.display_name}", counterparty_name=it.worker.name,
                payment_method="PIX", installment_count=1, source=FINANCE_SOURCE, created_at=now,
                payment_condition="a_vista" if payment_when == "paid" else "a_prazo",
                first_installment_date=min(end, today) if payment_when == "paid" else due_date,
                installment_frequency=None if payment_when == "paid" else "mensal",
            )
            if payment_when == "due":
                tx.installments = [
                    FinanceTransactionInstallment(
                        installment_number=1, due_date=due_date, amount=it.net, status="pendente", created_at=now,
                    )
                ]
            db.add(tx)
            db.flush()
            tx_id = tx.id
        db.add(LaborSettlementItem(
            settlement_id=settlement.id, worker_id=it.worker.id, days=it.days, worked_amount=it.worked,
            fixed_adjustment=it.fixed_adjustment, advances_open=it.advances_open, advances_deducted=it.deducted,
            net_amount=it.net, finance_transaction_id=tx_id,
        ))
        db.query(LaborEntry).filter(LaborEntry.id.in_(it.entry_ids)).update(
            {LaborEntry.status: "acertado", LaborEntry.settlement_id: settlement.id, LaborEntry.updated_at: now},
            synchronize_session="fetch",
        )
        if abs(it.fixed_adjustment) >= 0.005:
            adj_day = end
            adj = LaborEntry(
                organization_id=organization_id, farm_id=farm_id, season_id=season_for(db, farm_id, adj_day),
                work_date=adj_day, worker_id=it.worker.id, kind="ajuste_fixo", quantity=0, unit_label=None,
                unit_value=0, amount=it.fixed_adjustment, status="acertado", settlement_id=settlement.id,
                notes="Diferença entre o salário do mês e o custo do dia já apropriado aos setores.",
                created_by_user_id=user_id, created_at=now, updated_at=now,
            )
            adj.allocations = [LaborAllocation(plot_id=None, amount=it.fixed_adjustment)]
            db.add(adj)
    db.flush()
    return settlement


def cancel(db: Session, access: TeamAccess, organization_id: int, settlement_id: int) -> LaborSettlement:
    """Desfaz o acerto: os dias voltam a ficar em aberto, o ajuste do fixo some e o lançamento é estornado.
    Só antes de qualquer pagamento em Contas a pagar."""
    require(access, "settle")
    s = db.get(LaborSettlement, settlement_id)
    if not s or s.organization_id != organization_id or s.status != "confirmado":
        raise ValueError("Acerto não encontrado.")
    tx_ids = [i.finance_transaction_id for i in s.items if i.finance_transaction_id]
    txs = db.query(FinanceTransaction).filter(FinanceTransaction.id.in_(tx_ids)).all() if tx_ids else []
    for tx in txs:
        if finance_payables.settles_later(tx) and any(finance_payables.is_paid(i) for i in tx.installments):
            raise ValueError("Já há pagamento registrado deste acerto. Desfaça o pagamento em Contas a pagar antes.")
    now = app_now()
    for tx in txs:
        tx.is_reversed = True
        tx.reversed_at = now
    db.query(LaborEntry).filter(LaborEntry.settlement_id == s.id, LaborEntry.kind == "ajuste_fixo").update(
        {LaborEntry.status: "cancelado", LaborEntry.updated_at: now}, synchronize_session="fetch"
    )
    db.query(LaborEntry).filter(LaborEntry.settlement_id == s.id, LaborEntry.kind != "ajuste_fixo").update(
        {LaborEntry.status: "apontado", LaborEntry.settlement_id: None, LaborEntry.updated_at: now}, synchronize_session="fetch"
    )
    s.status = "cancelado"
    s.cancelled_at = now
    db.flush()
    return s


def pay(
    db: Session, access: TeamAccess, *, organization_id: int, settlement_id: int, paid_on: date, today: date,
    account_id: int | None = None, worker_ids: list[int] | None = None,
) -> int:
    """Confirma o pagamento das parcelas em aberto do acerto (todas ou de algumas pessoas). Usa o Contas a pagar."""
    require(access, "pay")
    s = db.get(LaborSettlement, settlement_id)
    if not s or s.organization_id != organization_id or s.status != "confirmado":
        raise ValueError("Acerto não encontrado.")
    ids = [
        i.finance_transaction_id for i in s.items
        if i.finance_transaction_id and (not worker_ids or i.worker_id in worker_ids)
    ]
    rows = (
        db.query(FinanceTransactionInstallment)
        .filter(FinanceTransactionInstallment.finance_transaction_id.in_(ids), FinanceTransactionInstallment.status != "pago")
        .all()
        if ids else []
    )
    if not rows:
        raise ValueError("Não há nada em aberto neste acerto.")
    total = round(sum(float(r.amount) for r in rows), 2)
    finance_payables.pay(
        db, s.farm_id, [r.id for r in rows], paid_on=paid_on, account_id=account_id or s.finance_account_id,
        amount=total, expected=total, today=today,
    )
    return len(rows)
