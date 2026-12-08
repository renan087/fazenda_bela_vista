"""Vales. Saem no Extrato como adiantamento (origem "Equipe e diárias", fora dos custos) e são
abatidos nos acertos. Passar do saldo é permitido só com confirmação de quem tem a permissão; a
dívida passa para os próximos acertos, com abatimento total ou parcial."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models import FinanceTransaction
from app.models.team import LaborAdvance, TeamWorker
from app.services import finance_payables
from app.services.team import ADVANCE_CATEGORY, FINANCE_SOURCE
from app.services.team.access import TeamAccess, require
from app.services.team.entries import _farm
from app.services.team.ledger import balance

MAX_ADVANCE = 1_000_000


class OverBalance(ValueError):
    """O vale passa do saldo: a tela mostra os números e pede a confirmação."""

    def __init__(self, balance_now: float, amount: float):
        self.balance_now = round(balance_now, 2)
        self.amount = round(amount, 2)
        self.debt = round(amount - max(balance_now, 0), 2) if balance_now > 0 else round(amount - balance_now, 2)
        super().__init__("O vale passa do saldo a receber. Confira os números e confirme.")


@dataclass(frozen=True)
class AdvanceCheck:
    balance_now: float
    amount: float
    balance_after: float

    @property
    def over(self) -> bool:
        return self.balance_after < 0


def check_advance(db: Session, access: TeamAccess, organization_id: int, worker_id: int, amount: float) -> AdvanceCheck:
    require(access, "advances")
    bal = balance(db, organization_id, worker_id).to_receive
    return AdvanceCheck(bal, round(float(amount), 2), round(bal - float(amount), 2))


def create_advance(
    db: Session, access: TeamAccess, *, organization_id: int, farm_id: int, worker_id: int, amount: float, day: date,
    today: date, method: str = "PIX", account_id: int | None = None, confirm_over_balance: bool = False,
    notes: str = "", user_id: int | None = None,
) -> LaborAdvance:
    require(access, "advances")
    _farm(db, organization_id, farm_id)
    worker = db.get(TeamWorker, worker_id)
    if not worker or worker.organization_id != organization_id:
        raise ValueError("Pessoa não encontrada.")
    amount = round(float(amount or 0), 2)
    if not 0 < amount <= MAX_ADVANCE:
        raise ValueError("Digite o valor do vale.")
    if not day or day > today:
        raise ValueError("Escolha um dia até hoje.")
    db.query(TeamWorker).filter(TeamWorker.id == worker_id).with_for_update().first()  # um vale por vez por pessoa
    check = check_advance(db, access, organization_id, worker_id, amount)
    if check.over and not confirm_over_balance:
        raise OverBalance(check.balance_now, amount)
    account = finance_payables._account(db, farm_id, account_id) if account_id else finance_payables._default_account(db, farm_id)
    now = app_now()
    tx = FinanceTransaction(
        farm_id=farm_id, finance_account_id=account.id, operation_type="despesa", launch_date=day, amount=amount,
        category=ADVANCE_CATEGORY, product_service=f"Vale · {worker.display_name}", counterparty_name=worker.name,
        payment_method=(method or "PIX")[:80], payment_condition="a_vista", installment_count=1, first_installment_date=day,
        source=FINANCE_SOURCE, notes=(notes or "").strip() or None, created_at=now,
    )
    db.add(tx)
    db.flush()
    advance = LaborAdvance(
        organization_id=organization_id, farm_id=farm_id, worker_id=worker_id, advance_date=day, amount=amount,
        method=(method or "PIX")[:40], balance_before=check.balance_now, over_balance=check.over,
        finance_transaction_id=tx.id, notes=(notes or "").strip() or None, created_by_user_id=user_id, created_at=now,
    )
    db.add(advance)
    db.flush()
    return advance


def cancel_advance(db: Session, access: TeamAccess, organization_id: int, advance_id: int) -> LaborAdvance:
    """Estorna um vale que ainda não foi abatido em nenhum acerto."""
    require(access, "advances")
    adv = db.get(LaborAdvance, advance_id)
    if not adv or adv.organization_id != organization_id or adv.status != "ativo":
        raise ValueError("Vale não encontrado.")
    from app.services.team.ledger import advances_open

    if advances_open(db, organization_id, adv.worker_id) < float(adv.amount) - 0.005:
        raise ValueError("Este vale já foi abatido num acerto. Cancele o acerto antes.")
    adv.status = "cancelado"
    if adv.finance_transaction_id:
        tx = db.get(FinanceTransaction, adv.finance_transaction_id)
        if tx:
            tx.is_reversed = True
            tx.reversed_at = app_now()
    db.flush()
    return adv
