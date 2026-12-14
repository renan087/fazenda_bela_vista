"""Gestão atômica da carteira de créditos pré-pagos do SiSGeo (ASTEC / organizações).

Garante controle de saldo multi-processo e multi-instância (PostgreSQL `pg_advisory_xact_lock` +
`SELECT ... FOR UPDATE`), registro imutável em `sisgeo_credit_ledger`, bloqueio quando saldo = 0
e estorno automático quando uma consulta externa não é cobrada.
"""

from __future__ import annotations

import hashlib
import struct
import threading
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.models.sisgeo_credits import SisgeoCreditLedger, SisgeoCreditWallet

_WALLET_LOCKS_GUARD = threading.Lock()
_WALLET_LOCKS: dict[int, threading.Lock] = {}


class InsufficientCreditsError(Exception):
    """Saldo de créditos insuficiente para emitir certidão oficial paga."""

    def __init__(self, message: str, *, balance: int = 0, required: int = 1) -> None:
        super().__init__(message)
        self.message = message
        self.balance = balance
        self.required = required
        self.status_code = 402


def _thread_lock(org_id: int | None) -> threading.Lock:
    key = int(org_id or 0)
    with _WALLET_LOCKS_GUARD:
        lock = _WALLET_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _WALLET_LOCKS[key] = lock
        return lock


def _lock_wallet_pg(db: Session, org_id: int | None) -> None:
    bind = db.get_bind()
    if getattr(getattr(bind, "dialect", None), "name", "") != "postgresql":
        return
    digest = hashlib.sha256(f"sisgeo:wallet:lock:{org_id if org_id is not None else 'global'}".encode("utf-8")).digest()
    lock_id = struct.unpack(">q", digest[:8])[0]
    db.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": lock_id})


def _org_clause(model: Any, org_id: int | None):
    return model.organization_id.is_(None) if org_id is None else model.organization_id == org_id


def _get_or_create_wallet(db: Session, org_id: int | None, *, for_update: bool = False) -> SisgeoCreditWallet:
    stmt = select(SisgeoCreditWallet).where(_org_clause(SisgeoCreditWallet, org_id))
    bind = db.get_bind()
    if for_update and getattr(getattr(bind, "dialect", None), "name", "") == "postgresql":
        stmt = stmt.with_for_update()
    wallet = db.execute(stmt).scalar_one_or_none()
    if wallet is None:
        wallet = SisgeoCreditWallet(organization_id=org_id, balance=0, total_purchased=0, total_consumed=0)
        db.add(wallet)
        db.flush()
    return wallet


def get_balance(db: Session, org_id: int | None) -> int:
    wallet = db.execute(select(SisgeoCreditWallet).where(_org_clause(SisgeoCreditWallet, org_id))).scalar_one_or_none()
    return int(wallet.balance) if wallet else 0


def list_all_balances(db: Session) -> dict[str, int]:
    """Retorna `{str(org_id) ou '': balance}` para todas as carteiras existentes."""
    rows = db.execute(select(SisgeoCreditWallet)).scalars().all()
    return {("" if w.organization_id is None else str(w.organization_id)): int(w.balance or 0) for w in rows}


def wallet_summary(db: Session, org_id: int | None, *, recent_limit: int = 15) -> dict[str, Any]:
    wallet = db.execute(select(SisgeoCreditWallet).where(_org_clause(SisgeoCreditWallet, org_id))).scalar_one_or_none()
    entries = db.execute(
        select(SisgeoCreditLedger)
        .where(_org_clause(SisgeoCreditLedger, org_id))
        .order_by(SisgeoCreditLedger.id.desc())
        .limit(recent_limit)
    ).scalars().all()
    return {
        "balance": int(wallet.balance) if wallet else 0,
        "total_purchased": int(wallet.total_purchased) if wallet else 0,
        "total_consumed": int(wallet.total_consumed) if wallet else 0,
        "entries": [
            {
                "id": e.id,
                "delta": e.delta,
                "balance_after": e.balance_after,
                "kind": e.kind,
                "service": e.service,
                "description": e.description,
                "actor_email": e.actor_email,
                "created_at": e.created_at.strftime("%d/%m/%Y %H:%M") if e.created_at else "",
            }
            for e in entries
        ],
    }


def add_credits(
    db: Session,
    org_id: int | None,
    amount: int,
    *,
    kind: str = "compra",
    service: str = "",
    reference_id: str = "",
    description: str = "",
    actor_email: str = "",
) -> int:
    """Adiciona (ou ajusta) créditos na carteira da organização de forma atômica."""
    if amount == 0:
        return get_balance(db, org_id)
    with _thread_lock(org_id):
        _lock_wallet_pg(db, org_id)
        wallet = _get_or_create_wallet(db, org_id, for_update=True)
        new_balance = int(wallet.balance) + int(amount)
        if new_balance < 0:
            raise InsufficientCreditsError(
                f"Saldo insuficiente para o ajuste solicitado (saldo atual: {wallet.balance}).",
                balance=int(wallet.balance),
                required=abs(int(amount)),
            )
        wallet.balance = new_balance
        if amount > 0 and kind in ("compra", "ajuste_admin"):
            wallet.total_purchased = int(wallet.total_purchased) + int(amount)
        elif amount > 0 and kind == "estorno":
            wallet.total_consumed = max(0, int(wallet.total_consumed) - int(amount))
        db.add(SisgeoCreditLedger(
            organization_id=org_id,
            delta=int(amount),
            balance_after=new_balance,
            kind=kind[:24],
            service=service[:48],
            reference_id=reference_id[:80],
            description=description[:240],
            actor_email=(actor_email or "")[:255],
        ))
        db.commit()
        return new_balance


def consume_credits(
    db: Session,
    org_id: int | None,
    cost: int,
    *,
    service: str,
    reference_id: str = "",
    description: str = "",
    actor_email: str = "",
) -> int:
    """Debita `cost` créditos atomicamente; levanta InsufficientCreditsError (402) se saldo < cost."""
    if cost <= 0:
        return get_balance(db, org_id)
    with _thread_lock(org_id):
        _lock_wallet_pg(db, org_id)
        wallet = _get_or_create_wallet(db, org_id, for_update=True)
        if int(wallet.balance) < cost:
            raise InsufficientCreditsError(
                f"Saldo insuficiente de créditos de certidões (disponível: {wallet.balance}, necessário: {cost}). "
                "Adquira créditos para emitir a CNE oficial em PDF.",
                balance=int(wallet.balance),
                required=cost,
            )
        new_balance = int(wallet.balance) - cost
        wallet.balance = new_balance
        wallet.total_consumed = int(wallet.total_consumed) + cost
        db.add(SisgeoCreditLedger(
            organization_id=org_id,
            delta=-cost,
            balance_after=new_balance,
            kind="consumo",
            service=service[:48],
            reference_id=reference_id[:80],
            description=description[:240],
            actor_email=(actor_email or "")[:255],
        ))
        db.commit()
        return new_balance


def refund_credits(
    db: Session,
    org_id: int | None,
    amount: int,
    *,
    service: str,
    reference_id: str = "",
    description: str = "Estorno automático por falha não cobrada na origem",
    actor_email: str = "",
) -> int:
    if amount <= 0:
        return get_balance(db, org_id)
    return add_credits(
        db,
        org_id,
        amount,
        kind="estorno",
        service=service,
        reference_id=reference_id,
        description=description,
        actor_email=actor_email,
    )
