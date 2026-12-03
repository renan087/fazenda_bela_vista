"""Trava única do estoque: quem lê um saldo para depois gravar passa por aqui (web e app)."""

from __future__ import annotations

from collections.abc import Iterable

from app.models.input_catalog import InputCatalog
from app.models.purchased_input import PurchasedInput


def lock_stock(db, input_ids: Iterable[int | None]) -> None:
    """Trava os insumos (sempre na mesma ordem) e relê os saldos dos lotes deles, até o fim da transação.

    Sem reler, um lote já carregado na sessão continuaria com o saldo de antes da espera e apagaria a baixa do outro.
    """
    ids = sorted({int(i) for i in input_ids if i})
    if not ids:
        return
    db.flush()  # a releitura não pode descartar o que esta transação já mudou
    db.query(InputCatalog.id).filter(InputCatalog.id.in_(ids)).order_by(InputCatalog.id).with_for_update().all()
    db.query(PurchasedInput).filter(PurchasedInput.input_id.in_(ids)).order_by(PurchasedInput.id).populate_existing().with_for_update().all()
