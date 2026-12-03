"""Máquinas no app: abastecimento, leitura de horímetro/hodômetro, defeito e manutenção feita.

Todas usam as regras do web (``inputs_hub`` e ``maintenance_board``). A consulta vai na referência.

- ``machine_fueling``: baixa o combustível do estoque (ou registra o do posto). Sem saldo, fica **retida**.
- ``machine_reading``: leitura avulsa. No campo os registros podem chegar fora de ordem, então a leitura é
  conferida pela data (entre a anterior e a seguinte), e não contra a mais recente.
- ``maintenance``: o ``record_uuid`` é o da própria manutenção, então um defeito registrado sem internet pode
  ser concluído antes de subir, e as fotos ficam ligadas a ela. ``kind``: ``defect`` | ``done`` | ``postpone``.
  Custos, oficina, peças compradas fora, planos e Financeiro ficam no web.
"""

from __future__ import annotations

import math
from datetime import timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, joinedload, selectinload

from app.core.timezone import today_in_app_timezone
from app.models import EquipmentAsset, EquipmentMaintenance, EquipmentMaintenancePlan, InputCatalog, PurchasedInput
from app.repositories.farm import FarmRepository
from app.services import inputs_hub, maintenance_board
from app.services.forms import _resolve_season_for_farm
from app.services.mobile.entities import OpRejected, _int
from app.services.mobile.fertilization_entities import NOTES_MAX, RESCHEDULE_DAYS, _day, _stock_held, _text
from app.services.mobile.scope import MobileScope
from app.services.mobile.stock_entities import _catalog_item, _check_integer, _farm, _quantity

MAX_LITERS = 20_000
MAX_METER = 9_999_999
MAX_PRICE = 1_000
DESCRIPTION_MAX = 220
HISTORY_DAYS = 60
MAX_HISTORY = 300
OPEN_STATUSES = ("agendada", "em_andamento")

MSG_DONE = "Esta manutenção já foi concluída (pelo web ou por outro aparelho)."
MSG_GONE = "Esta manutenção não existe mais no SiSFarm Web."


def _asset(db: Session, farm_id: int, asset_id) -> EquipmentAsset:
    asset = db.get(EquipmentAsset, _int(asset_id) or 0)
    if not asset or asset.farm_id != farm_id:
        raise OpRejected("invalid", "Máquina não encontrada nesta fazenda.", "asset_id")
    if asset.disposed_at or asset.status == "baixado":
        raise OpRejected("invalid", f"{asset.name} foi baixada no SiSFarm Web.", "asset_id")
    return asset


def _number(value, field: str, message: str, maximum: float, *, places: int = 2) -> float | None:
    if value in (None, ""):
        return None
    try:
        number = round(float(str(value).replace(",", ".")), places)
    except (TypeError, ValueError):
        raise OpRejected("invalid", message, field) from None
    if not math.isfinite(number) or not 0 < number <= maximum:
        raise OpRejected("invalid", message, field)
    return number


def _meter(value) -> float | None:
    return _number(value, "meter", "Confira a leitura do horímetro ou hodômetro.", MAX_METER)


def _br(value: float) -> str:
    return f"{value:.2f}".replace(".", ",")  # "1250.00" seria lido como milhar


class MachineFuelingHandler:
    """Abastecimento de uma máquina."""

    entity = "machine_fueling"
    module = "assets"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        asset = _asset(db, farm_id, payload.get("asset_id"))
        if not inputs_hub.uses_fuel(asset):
            raise OpRejected("invalid", f"{asset.name} não está marcada como máquina que usa combustível.", "asset_id")
        liters = _number(payload.get("liters"), "liters", "Confira quantos litros foram abastecidos.", MAX_LITERS)
        if liters is None:
            raise OpRejected("invalid", "Informe quantos litros foram abastecidos.", "liters")
        source = "posto" if payload.get("source") == "posto" else "estoque"
        input_id = None
        price = None
        if source == "estoque":
            item = _catalog_item(db, scope, payload.get("input_id"))
            if item.item_type != "combustivel":
                raise OpRejected("invalid", f"{item.name} não é combustível.", "input_id")
            input_id = item.id
        else:
            price = _number(payload.get("price"), "price", "Confira o preço por litro.", MAX_PRICE)
        day = _day(payload.get("date"), "date")
        meter = _meter(payload.get("meter"))
        return {"farm_id": farm_id, "asset": asset, "day": day, "line": {
            "asset_id": str(asset.id), "liters": _br(liters), "meter": _br(meter) if meter else None, "date": day.isoformat(),
            "source": source, "input_id": input_id, "price": _br(price) if price else None,
            "notes": _text(payload.get("notes"), 240)}}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        repo = FarmRepository(db)
        asset = values["asset"]
        try:
            [fueling] = inputs_hub.register_fuelings(
                repo, db, [{**values["line"], "responsible": user.display_name or user.name}], assets={asset.id: asset},
                farm_id=values["farm_id"], season_id=_resolve_season_for_farm(repo, values["farm_id"], values["day"], None),
                user_id=user.id, by_date=True, commit=False)
        except ValueError as error:
            _stock_held(error)
        return {"fueling_id": fueling.id}


class MachineReadingHandler:
    """Leitura avulsa do horímetro ou hodômetro."""

    entity = "machine_reading"
    module = "assets"
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        asset = _asset(db, farm_id, payload.get("asset_id"))
        meter = _meter(payload.get("meter"))
        if meter is None:
            raise OpRejected("invalid", "Informe a leitura atual.", "meter")
        return {"farm_id": farm_id, "asset": asset, "meter": meter, "day": _day(payload.get("date"), "date")}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        del record_uuid
        try:
            row = inputs_hub.register_meter_reading(db, values["asset"], values["meter"], values["day"], user_id=user.id,
                                                    by_date=True, commit=False)
        except ValueError as error:
            raise OpRejected("invalid", str(error), "meter") from None
        return {"reading_id": row.id}


class MaintenanceHandler:
    """Defeito encontrado, manutenção feita ou adiada."""

    entity = "maintenance"
    module = "assets"
    model = EquipmentMaintenance
    pullable = False
    push_actions = ("create",)
    custom = True

    def media_farm(self, db: Session, record_uuid) -> int | None:
        return db.execute(select(EquipmentAsset.farm_id).join(EquipmentMaintenance, EquipmentMaintenance.asset_id == EquipmentAsset.id)
                          .where(EquipmentMaintenance.uuid == record_uuid)).scalar_one_or_none()

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm(scope, payload)
        kind = payload.get("kind")
        values: dict[str, Any] = {"farm_id": farm_id, "kind": kind, "notes": _text(payload.get("notes"), NOTES_MAX)}
        if kind == "postpone":
            day = _day(payload.get("date"), "date", future_days=RESCHEDULE_DAYS)
            if day < today_in_app_timezone() - timedelta(days=1):  # o dia pode ter virado entre registrar e subir
                raise OpRejected("invalid", "Escolha uma data a partir de hoje.", "date")
            return {**values, "day": day}
        if kind not in ("defect", "done"):
            raise OpRejected("invalid", "Registro de manutenção inválido.", "kind")
        values.update(day=_day(payload.get("date"), "date"), meter=_meter(payload.get("meter")))
        if kind == "defect":
            description = _text(payload.get("description"), DESCRIPTION_MAX)
            if not description:
                raise OpRejected("invalid", "Descreva o defeito.", "description")
            return {**values, "asset": _asset(db, farm_id, payload.get("asset_id")), "description": description,
                    "stopped": payload.get("stopped") is True}
        raw = payload.get("parts") or []
        if not isinstance(raw, list) or len(raw) > maintenance_board.MAX_PARTS or not all(isinstance(i, dict) for i in raw):
            raise OpRejected("invalid", "Confira as peças usadas.", "parts")
        parts: dict[tuple, dict] = {}
        for entry in raw:
            item = _catalog_item(db, scope, entry.get("input_id"))
            unit = _text(entry.get("unit"), 20) or item.default_unit
            quantity = _quantity(entry.get("quantity"), item.name, allow_zero=False)
            _check_integer(item, unit, quantity)
            if (item.id, unit) in parts:
                raise OpRejected("invalid", f"{item.name} aparece duas vezes.", "parts")
            parts[(item.id, unit)] = {"source": "estoque", "input_id": item.id, "quantity": quantity, "unit": unit, "description": item.name}
        return {**values, "parts": list(parts.values())}

    def apply(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        found = db.execute(select(EquipmentMaintenance).where(EquipmentMaintenance.uuid == record_uuid).with_for_update()).scalar_one_or_none()
        if found is not None and (not found.asset or found.asset.farm_id != values["farm_id"]):
            raise OpRejected("invalid_id", MSG_GONE)
        if values["kind"] == "defect":
            if found is not None:
                return {"maintenance_id": found.id, "duplicate": True}
            return self._defect(db, user, record_uuid, values)
        if found is None:
            raise OpRejected("deleted", MSG_GONE)
        if found.status == "concluida":
            raise OpRejected("already_done", MSG_DONE)
        if found.status not in OPEN_STATUSES:
            raise OpRejected("cancelled", "Esta manutenção foi cancelada no SiSFarm Web.")
        if values["kind"] == "postpone":
            if found.status != "agendada":
                raise OpRejected("started", "Esta manutenção já começou: não dá para adiar.")
            maintenance_board.reschedule(db, found, values["day"])
            self._add_note(found, values["notes"])
            db.flush()
            return {"maintenance_id": found.id}
        return self._done(db, user, found, values)

    @staticmethod
    def _add_note(maintenance: EquipmentMaintenance, note: str | None) -> None:
        if note:
            maintenance.notes = f"{maintenance.notes}\n{note}" if maintenance.notes else note

    @staticmethod
    def _check_meter(db: Session, asset, values: dict[str, Any]) -> None:
        if values["meter"] is None:
            return
        try:
            inputs_hub.check_meter_by_date(db, asset, values["meter"], values["day"])
        except ValueError as error:
            raise OpRejected("invalid", str(error), "meter") from None

    def _defect(self, db: Session, user, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        asset = values["asset"]
        self._check_meter(db, asset, values)
        maintenance = EquipmentMaintenance(
            uuid=record_uuid, asset_id=asset.id, maintenance_type="corretiva", description=values["description"],
            # Parada: já conta como em manutenção. Trabalhando: entra na lista do que falta fazer.
            status="em_andamento" if values["stopped"] else "agendada", machine_stopped=values["stopped"],
            maintenance_date=values["day"], meter_reading_hours=values["meter"],
            responsible_name=user.display_name or user.name, notes=values["notes"])
        db.add(maintenance)
        db.flush()
        maintenance_board.sync_asset_status(db, maintenance, asset)
        db.flush()
        return {"maintenance_id": maintenance.id}

    def _done(self, db: Session, user, maintenance: EquipmentMaintenance, values: dict[str, Any]) -> dict[str, Any]:
        self._check_meter(db, maintenance.asset, values)
        maintenance.status = "concluida"
        maintenance.maintenance_date = values["day"]
        if values["meter"] is not None:
            maintenance.meter_reading_hours = values["meter"]
        maintenance.responsible_name = user.display_name or user.name
        self._add_note(maintenance, values["notes"])
        # Peças compradas fora (com preço) são do web: continuam como estão.
        outside = [{"source": "fora", "input_id": None, "quantity": float(p.quantity or 0), "unit": p.unit or "un",
                    "description": p.description, "unit_cost": float(p.unit_cost or 0)} for p in maintenance.parts if p.source != "estoque"]
        maintenance_board.sync_asset_status(db, maintenance, maintenance.asset)
        db.flush()
        try:
            maintenance_board.apply_parts(FarmRepository(db), maintenance, values["parts"] + outside, farm_id=maintenance.asset.farm_id)
        except ValueError as error:
            _stock_held(error)
        following = maintenance_board.create_next_from_plan(db, maintenance)
        db.flush()
        return {"maintenance_id": maintenance.id, "next_date": following.next_due_date.isoformat() if following and following.next_due_date else None}


def machines_payload(db: Session, scope: MobileScope, farm_ids: list[int]) -> dict[str, Any]:
    """Máquinas e bens em uso, o que há para fazer, o histórico recente e as peças e combustíveis do estoque. Sem custos."""
    if not scope.can_read("assets") or not farm_ids:
        return {"machines": [], "maintenances": [], "machine_history": [], "machine_stock": []}
    today = today_in_app_timezone()
    since = today - timedelta(days=HISTORY_DAYS)
    assets = (db.query(EquipmentAsset).filter(EquipmentAsset.farm_id.in_(farm_ids), EquipmentAsset.disposed_at.is_(None),
                                              EquipmentAsset.status != "baixado").order_by(EquipmentAsset.name).all())
    by_id = {a.id: a for a in assets}
    maintenances = (db.query(EquipmentMaintenance)
                    .options(selectinload(EquipmentMaintenance.parts), joinedload(EquipmentMaintenance.plan))
                    .filter(EquipmentMaintenance.asset_id.in_(list(by_id))).all()) if by_id else []
    plans = db.query(EquipmentMaintenancePlan).filter(EquipmentMaintenancePlan.asset_id.in_(list(by_id))).all() if by_id else []
    cards = {c["id"]: c for c in inputs_hub.build_machines(db, assets, maintenances, plans, today, None)}

    machines = [{
        "id": a.id, "farm_id": a.farm_id, "name": a.name, "category": a.category,
        "detail": " · ".join(str(x) for x in (a.brand_model, a.plate or a.asset_code) if x) or None,
        "machine": cards[a.id]["is_machine"], "fuel": cards[a.id]["uses_fuel"], "stopped": a.status == "em_manutencao",
        "meter": round(cards[a.id]["meter"], 2), "unit": cards[a.id]["meter_unit"],
    } for a in assets]

    items, history = [], []
    for m in maintenances:
        asset = by_id[m.asset_id]
        if m.status in OPEN_STATUSES:
            state = maintenance_board.situation(m, cards[asset.id]["meter"], cards[asset.id]["meter_unit"], today)
            stock_parts = [{"input_id": p.input_id, "name": p.description, "quantity": float(p.quantity or 0), "unit": p.unit or "un",
                            "deducted": p.stock_output_id is not None} for p in m.parts if p.source == "estoque" and p.input_id]
            if not m.parts and m.plan:  # o plano já diz quais peças costumam ser trocadas
                stock_parts = [{"input_id": _int(p.get("input_id")), "name": str(p.get("description") or "Peça"),
                                "quantity": inputs_hub._f(p.get("quantity")), "unit": str(p.get("unit") or "un"), "deducted": False}
                               for p in maintenance_board.plan_default_parts(m.plan)
                               if _int(p.get("input_id")) and inputs_hub._f(p.get("quantity")) > 0]
            items.append({
                "uuid": str(m.uuid), "asset_id": asset.id, "farm_id": asset.farm_id, "date": m.maintenance_date.isoformat(),
                "type": m.maintenance_type, "status": m.status, "description": m.description, "notes": m.notes,
                "responsible": m.responsible_name, "workshop": m.supplier_name, "stopped": bool(m.machine_stopped),
                "due_meter": float(m.next_due_hours) if m.next_due_hours else None, "when": state["when"], "bucket": state["bucket"],
                "by_meter": bool(m.plan and m.plan.interval_hours), "meter_only": maintenance_board.due_by_meter_only(m), "parts": stock_parts,
                "outside_parts": [p.description for p in m.parts if p.source != "estoque"],
            })
        elif m.status == "concluida" and m.maintenance_date >= since:
            history.append({"id": f"m{m.id}", "uuid": str(m.uuid), "asset_id": asset.id, "farm_id": asset.farm_id, "kind": "maintenance",
                            "date": m.maintenance_date.isoformat(), "title": m.description, "liters": None,
                            "meter": float(m.meter_reading_hours) if m.meter_reading_hours else None, "by": m.responsible_name})
    for f in inputs_hub.list_fuelings(db, list(by_id)):
        if f.fueling_date >= since:
            history.append({"id": f"f{f.id}", "uuid": None, "asset_id": f.asset_id, "farm_id": by_id[f.asset_id].farm_id, "kind": "fueling",
                            "date": f.fueling_date.isoformat(), "title": "Do posto" if f.source == "posto" else "Do tanque da fazenda",
                            "liters": float(f.liters), "meter": float(f.meter_reading) if f.meter_reading else None, "by": f.responsible_name})
    items.sort(key=lambda i: ({"late": 0, "doing": 1, "soon": 2}.get(i["bucket"], 3), i["date"]))
    history.sort(key=lambda h: (h["date"], h["id"]), reverse=True)

    fuels = {i for (i,) in db.query(InputCatalog.id).filter(InputCatalog.organization_id == scope.organization_id, InputCatalog.item_type == "combustivel")}
    active = {i for (i,) in db.query(InputCatalog.id).filter(InputCatalog.organization_id == scope.organization_id, InputCatalog.is_active.is_(True))}
    stock = []
    for farm_id in sorted({a.farm_id for a in assets}):
        rows = {(o["input_id"], o["unit"]): {"input_id": o["input_id"], "name": o["name"], "unit": o["unit"], "available": o["available"]}
                for o in maintenance_board.stock_options(db, farm_id, today)}
        # Combustível zerado continua na lista: o abastecimento pode ser registrado e fica retido até a entrada.
        for lot in db.query(PurchasedInput).filter(PurchasedInput.farm_id == farm_id, PurchasedInput.input_id.in_(fuels or {-1})):
            rows.setdefault((lot.input_id, lot.package_unit), {"input_id": lot.input_id, "name": lot.input_catalog.name,
                                                               "unit": lot.package_unit, "available": 0.0})
        stock += [{**r, "farm_id": farm_id, "fuel": r["input_id"] in fuels, "integer": inputs_hub.is_integer_unit(r["unit"])}
                  for r in rows.values() if r["input_id"] in active]
    stock.sort(key=lambda r: (r["farm_id"], not r["fuel"], r["name"].lower()))
    return {"machines": machines, "maintenances": items, "machine_history": history[:MAX_HISTORY], "machine_stock": stock}
