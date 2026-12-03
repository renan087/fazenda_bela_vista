"""Estoque no app: registrar uso de insumo e contar o galpão (a consulta vai na referência).

As duas operações usam as regras do web (``inputs_hub.register_uses`` e ``forms.register_stock_inventory``).

- ``stock_use``: um ou mais itens para um setor (ou sem setor). Sem saldo, fica **retida** no aparelho.
- ``stock_count``: cada item leva o saldo que o aparelho mostrava na hora da contagem (``expected``). Se o
  saldo do servidor mudou desde então, nada é aplicado: não dá para saber se a mudança veio antes ou depois
  de contar, e ajustar às cegas apagaria um uso ou uma compra de outra pessoa.
"""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import timedelta
from typing import Any

from sqlalchemy.orm import Session, joinedload

from app.core.timezone import today_in_app_timezone
from app.models import InputCatalog, Plot, PurchasedInput, StockOutput
from app.repositories.farm import FarmRepository
from app.services import inputs_hub
from app.services.forms import _catalog_available_stock, _resolve_season_for_plot, register_stock_inventory
from app.services.mobile.entities import OpRejected, _int
from app.services.mobile.fertilization_entities import NOTES_MAX, _day, _stock_held, _text
from app.services.mobile.scope import MobileScope

MAX_USE_ITEMS = 30
MAX_COUNT_ITEMS = 500
USE_NOTES_MAX = 240
RECENT_DAYS = 30
MAX_ROWS = 300


def _quantity(value, label: str, *, allow_zero: bool) -> float:
    try:
        quantity = round(float(str(value).replace(",", ".")), 2)
    except (TypeError, ValueError):
        raise OpRejected("invalid", f"Quantidade inválida em {label}.", "items") from None
    # "nan" passa pelo float(): a comparação abaixo também o recusa.
    if not (0 <= quantity <= inputs_hub.MAX_COUNT_QUANTITY) or (quantity == 0 and not allow_zero):
        raise OpRejected("invalid", f"Confira a quantidade de {label}.", "items")
    return quantity


def _catalog_item(db: Session, scope: MobileScope, input_id) -> InputCatalog:
    item = db.get(InputCatalog, _int(input_id) or 0)
    if not item or item.organization_id != scope.organization_id or item.item_type not in inputs_hub.STOCK_TYPES:
        raise OpRejected("invalid", "Item não encontrado no cadastro.", "items")
    if not item.is_active:
        raise OpRejected("invalid", f"{item.name} foi arquivado no SiSFarm Web.", "items")
    return item


def _lines(payload: dict, limit: int, empty: str) -> list[dict]:
    raw = payload.get("items")
    if not isinstance(raw, list) or not raw or len(raw) > limit or not all(isinstance(i, dict) for i in raw):
        raise OpRejected("invalid", empty, "items")
    return raw


def _farm(scope: MobileScope, payload: dict) -> int:
    farm_id = _int(payload.get("farm_id"))
    if farm_id is None or farm_id not in scope.farm_ids:
        raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
    return farm_id


def _check_integer(item: InputCatalog, unit: str, quantity: float) -> None:
    if inputs_hub.is_integer_unit(unit) and abs(quantity - round(quantity)) > 1e-9:
        raise OpRejected("invalid", f"{item.name} é contado em {unit}: use número inteiro.", "items")


class StockUseHandler:
    """Uso de insumo, combustível ou suprimento (a "saída" do web)."""

    entity = "stock_use"
    module = "inputs"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        plot = None
        if payload.get("plot_id") not in (None, ""):
            plot = db.get(Plot, _int(payload.get("plot_id")) or 0)
            if not plot or plot.farm_id != farm_id:
                raise OpRejected("invalid", "Setor não encontrado nesta fazenda.", "plot_id")
        day = _day(payload.get("movement_date"), "movement_date")
        notes = _text(payload.get("notes"), USE_NOTES_MAX)
        lines = []
        for entry in _lines(payload, MAX_USE_ITEMS, "Informe o que foi usado."):
            item = _catalog_item(db, scope, entry.get("input_id"))
            unit = _text(entry.get("unit"), 20) or item.default_unit
            quantity = _quantity(entry.get("quantity"), item.name, allow_zero=False)
            _check_integer(item, unit, quantity)
            # número com vírgula: "1.250" seria lido como mil duzentos e cinquenta
            lines.append({"input_id": item.id, "plot_id": str(plot.id) if plot else None, "unit": unit,
                          "quantity": f"{quantity:.2f}".replace(".", ","), "date": day.isoformat(), "notes": notes})
        return {"farm_id": farm_id, "plot": plot, "day": day, "lines": lines}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del user, record_uuid
        repo = FarmRepository(db)
        plot = values["plot"]
        try:
            outputs = inputs_hub.register_uses(
                repo, values["lines"], farm_id=values["farm_id"],
                season_id=_resolve_season_for_plot(repo, plot, values["day"]),
                plots={plot.id: plot} if plot else {}, commit=False,
            )
        except ValueError as error:
            text = str(error)
            # "Linha 2: Estoque insuficiente…" também é falta de saldo
            _stock_held(ValueError(text.split(": ", 1)[1]) if text.startswith("Linha ") and ": Estoque insuficiente" in text else error)
        return {"output_ids": [o.id for o in outputs]}


class StockCountHandler:
    """Contagem do galpão: ajusta o saldo para o que foi contado."""

    entity = "stock_count"
    module = "inputs"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        day = _day(payload.get("count_date"), "count_date")
        items, seen = [], set()
        for entry in _lines(payload, MAX_COUNT_ITEMS, "Conte ao menos um item."):
            item = _catalog_item(db, scope, entry.get("input_id"))
            if item.id in seen:
                raise OpRejected("invalid", f"{item.name} aparece duas vezes na contagem.", "items")
            seen.add(item.id)
            unit = (item.default_unit or "kg").strip()
            if (_text(entry.get("unit"), 20) or unit) != unit:
                raise OpRejected("invalid", f"A unidade de {item.name} mudou no cadastro. Sincronize e conte de novo.", "items")
            counted = _quantity(entry.get("counted"), item.name, allow_zero=True)
            _check_integer(item, unit, counted)
            try:
                expected = round(float(str(entry.get("expected")).replace(",", ".")), 2)
                if not math.isfinite(expected):
                    raise ValueError
            except (TypeError, ValueError):
                raise OpRejected("invalid", f"Falta o saldo de {item.name} na hora da contagem.", "items") from None
            items.append({"input_id": item.id, "name": item.name, "unit": unit, "counted_quantity": counted, "expected": expected})
        return {"farm_id": farm_id, "day": day, "items": items, "notes": _text(payload.get("notes"), NOTES_MAX)}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        repo = FarmRepository(db)
        ids = sorted(i["input_id"] for i in values["items"])
        # Mesma trava da saída manual: ninguém baixa estes itens entre a comparação e o ajuste.
        db.query(InputCatalog.id).filter(InputCatalog.id.in_(ids)).order_by(InputCatalog.id).with_for_update().all()
        changed = []
        for item in values["items"]:
            current = _catalog_available_stock(repo, item["input_id"], values["farm_id"], item["unit"])
            if not abs(current - item["expected"]) < 0.005:
                changed.append(f"{item['name']} (era {inputs_hub.br_qty(item['expected'], item['unit'])}, "
                               f"agora {inputs_hub.br_qty(current, item['unit'])})")
        if changed:
            more = f" e mais {len(changed) - 5}" if len(changed) > 5 else ""
            raise OpRejected("stock_changed", "O saldo mudou desde a contagem: " + ", ".join(changed[:5]) + more
                             + ". Nada foi ajustado. Confira esses itens e envie a contagem de novo.", "items")
        try:
            session, adjustments = register_stock_inventory(repo, {
                "farm_id": values["farm_id"], "inventory_date": values["day"].isoformat(),
                "responsible_name": user.display_name or user.name,
                "notes": values["notes"] or "Contagem do galpão pelo app", "items": values["items"],
            }, commit=False)
        except ValueError as error:
            if str(error).startswith("Estoque insuficiente"):
                raise OpRejected("expired_lot", "Um item contado tem lote vencido com saldo, que não dá para baixar pelo app. "
                                 "Resolva o lote no SiSFarm Web e envie a contagem de novo.", "items") from None
            raise OpRejected("invalid", str(error)) from None
        return {"session_id": session.id, "adjustments": adjustments}


def stock_payload(db: Session, scope: MobileScope, farm_ids: list[int]) -> dict[str, Any]:
    """Itens com entrada em cada fazenda (a mesma lista da contagem do web) e os últimos usos."""
    if not scope.can_read("inputs") or not farm_ids:
        return {"stock_items": [], "stock_recent": []}
    today = today_in_app_timezone()
    rows: dict[tuple, dict[str, Any]] = {}
    units: dict[tuple, set] = defaultdict(set)
    lots = (db.query(PurchasedInput, InputCatalog).join(InputCatalog, InputCatalog.id == PurchasedInput.input_id)
            .filter(InputCatalog.organization_id == scope.organization_id, InputCatalog.is_active.is_(True),
                    InputCatalog.item_type.in_(inputs_hub.STOCK_TYPES)).all())
    for lot, item in lots:
        default = (item.default_unit or "kg").strip()
        for farm_id in (farm_ids if lot.farm_id is None else [lot.farm_id]):
            if farm_id not in scope.farm_ids:
                continue
            quantity = float(lot.available_quantity or 0)
            units[(farm_id, item.id)].add(lot.package_unit)
            row = rows.setdefault((farm_id, item.id, lot.package_unit), {
                "farm_id": farm_id, "input_id": item.id, "name": item.name, "unit": lot.package_unit,
                "group": inputs_hub.GROUP_LABELS[inputs_hub.item_group(item.item_type, item.category)],
                "integer": inputs_hub.is_integer_unit(lot.package_unit), "default": lot.package_unit == default,
                "available": 0.0, "system": 0.0, "next_expiry": None, "low_stock": float(item.low_stock_threshold or 0),
            })
            row["system"] = round(row["system"] + quantity, 2)
            if quantity > 0 and (lot.expiration_date is None or lot.expiration_date >= today):
                row["available"] = round(row["available"] + quantity, 2)
                if lot.expiration_date and (row["next_expiry"] is None or lot.expiration_date.isoformat() < row["next_expiry"]):
                    row["next_expiry"] = lot.expiration_date.isoformat()
    items = []
    for (farm_id, input_id, _unit), row in rows.items():
        # Item comprado em mais de uma unidade: o inventário só enxerga a do cadastro, então conta-se no web.
        row["countable"] = row.pop("default") and len(units[(farm_id, input_id)]) == 1
        items.append(row)
    items.sort(key=lambda r: (r["farm_id"], r["group"], r["name"].lower(), r["unit"]))

    recent = (db.query(StockOutput).options(joinedload(StockOutput.input_catalog))
              .filter(StockOutput.farm_id.in_(farm_ids), StockOutput.reference_type == inputs_hub.MANUAL_REFERENCE,
                      StockOutput.movement_date >= today - timedelta(days=RECENT_DAYS))
              .order_by(StockOutput.movement_date.desc(), StockOutput.id.desc()).limit(MAX_ROWS).all())
    return {
        "stock_items": items,
        "stock_recent": [{"id": o.id, "farm_id": o.farm_id, "plot_id": o.plot_id, "date": o.movement_date.isoformat(),
                          "name": o.input_catalog.name if o.input_catalog else "Item", "unit": o.unit,
                          "quantity": f"{float(o.quantity):.2f}", "notes": o.notes} for o in recent],
    }
