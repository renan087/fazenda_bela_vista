"""Página Manutenções: situação de cada serviço, indicadores, peças (estoque × compradas fora) e planos.

Regras que evitam lançamentos duplicados:
- Peça do estoque gera só a saída do estoque (custo médio do lote), nunca uma despesa nova.
- O Financeiro recebe apenas o que foi pago na hora: peças compradas fora + serviço.
- O horímetro/hodômetro informado na manutenção já é a leitura da máquina (não se grava outra).
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, timedelta

from app.models.equipment_maintenance import EquipmentMaintenance
from app.models.equipment_maintenance_part import EquipmentMaintenancePart
from app.models.purchased_input import PurchasedInput
from app.models.stock_output import StockOutput
from app.services import inputs_hub as _ih
from app.services.inputs_hub import DUE_SOON_DAYS, DUE_SOON_HOURS, br_money, br_number
from app.services.stock_lock import lock_stock

STATUS_LABELS = {"agendada": "Agendada", "em_andamento": "Em andamento", "concluida": "Feita", "cancelada": "Cancelada"}
TYPE_LABELS = {"preventiva": "Preventiva", "corretiva": "Corretiva", "inspecao": "Inspeção"}
STOCK_STATUSES = {"em_andamento", "concluida"}  # só aqui as peças do estoque saem do estoque
MAX_PARTS = 40


def _f(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def br_date(value: date | None) -> str:
    return value.strftime("%d/%m/%Y") if value else ""


def total_cost(m: EquipmentMaintenance) -> float:
    return round(_f(m.service_cost) + _f(m.parts_cost), 2)


def payable_amount(m: EquipmentMaintenance) -> float:
    """O que vai para o Financeiro: serviço + peças compradas fora (peças do estoque já foram pagas)."""
    parts = list(m.parts or [])
    if not parts:
        return total_cost(m)
    outside = sum(_f(p.total_cost) for p in parts if p.source != "estoque")
    return round(_f(m.service_cost) + outside, 2)


# ---------------------------------------------------------------- estoque

def stock_options(db, farm_id: int | None, today: date) -> list[dict]:
    """Itens com saldo no estoque da fazenda, com o custo médio por unidade."""
    if not farm_id:
        return []
    lots = (
        db.query(PurchasedInput)
        .filter(PurchasedInput.farm_id == farm_id, PurchasedInput.input_id.isnot(None), PurchasedInput.available_quantity > 0)
        .all()
    )
    grouped: dict[tuple, dict] = {}
    for lot in lots:
        if lot.expiration_date and lot.expiration_date < today:
            continue
        key = (lot.input_id, lot.package_unit)
        row = grouped.setdefault(key, {"input_id": lot.input_id, "unit": lot.package_unit, "available": 0.0, "value": 0.0,
                                       "name": (lot.input_catalog.name if lot.input_catalog else lot.name)})
        available = _f(lot.available_quantity)
        unit_cost = _f(lot.total_cost) / max(_f(lot.total_quantity), 1)
        row["available"] += available
        row["value"] += available * unit_cost
    options = []
    for row in grouped.values():
        available = round(row["available"], 2)
        options.append({
            "input_id": row["input_id"], "name": row["name"], "unit": row["unit"], "available": available,
            "unit_cost": round(row["value"] / available, 4) if available else 0,
        })
    options.sort(key=lambda o: o["name"].lower())
    return options


def _restore_stock_output(db, output_id: int | None) -> None:
    """Devolve ao estoque uma saída feita pela manutenção (sem commit)."""
    from app.services.forms import _manual_stock_output_allocations

    output = db.get(StockOutput, output_id) if output_id else None
    if not output:
        return

    class _Repo:  # _manual_stock_output_allocations só usa .db
        pass

    holder = _Repo()
    holder.db = db
    allocations = _manual_stock_output_allocations(holder, output.id)
    for allocation in allocations:
        lot = allocation.purchased_input
        if lot:
            lot.available_quantity = round(_f(lot.available_quantity) + _f(allocation.quantity), 2)
            db.add(lot)
        db.delete(allocation)
    if not allocations and output.purchased_input:
        lot = output.purchased_input
        lot.available_quantity = round(_f(lot.available_quantity) + _f(output.quantity), 2)
        db.add(lot)
    db.delete(output)


def restore_parts(db, maintenance: EquipmentMaintenance) -> None:
    lock_stock(db, [part.input_id for part in maintenance.parts or [] if part.stock_output_id])
    for part in list(maintenance.parts or []):
        if part.stock_output_id:
            _restore_stock_output(db, part.stock_output_id)
            part.stock_output_id = None
    db.flush()


def parse_parts(raw: str | None) -> list[dict]:
    """Lê o JSON de peças do formulário e valida cada linha."""
    try:
        items = json.loads(raw or "[]")
    except (TypeError, ValueError):
        raise ValueError("Não foi possível ler a lista de peças. Recarregue a página e tente de novo.")
    if not isinstance(items, list):
        raise ValueError("Lista de peças inválida.")
    if len(items) > MAX_PARTS:
        raise ValueError(f"Informe no máximo {MAX_PARTS} peças por manutenção.")
    parts = []
    for item in items:
        if not isinstance(item, dict):
            continue
        source = "estoque" if item.get("source") == "estoque" else "fora"
        qty = _f(item.get("quantity"))
        desc = str(item.get("description") or "").strip()[:220]
        if qty <= 0:
            raise ValueError(f"Informe a quantidade de “{desc or 'peça'}”.")
        if source == "estoque":
            try:
                input_id = int(item.get("input_id"))
            except (TypeError, ValueError):
                raise ValueError("Escolha a peça do estoque.")
            parts.append({"source": source, "input_id": input_id, "quantity": round(qty, 2),
                          "unit": str(item.get("unit") or "").strip()[:20] or "un", "description": desc})
        else:
            if not desc:
                raise ValueError("Descreva a peça comprada fora.")
            unit_cost = _f(item.get("unit_cost"))
            if unit_cost < 0:
                raise ValueError("O valor da peça não pode ser negativo.")
            parts.append({"source": source, "input_id": None, "quantity": round(qty, 2),
                          "unit": str(item.get("unit") or "un").strip()[:20] or "un", "description": desc,
                          "unit_cost": round(unit_cost, 4)})
    return parts


def _signature(parts) -> list:
    return sorted(
        (p["source"], p.get("input_id"), round(_f(p["quantity"]), 2), p.get("unit") or "", (p.get("description") or "") if p["source"] != "estoque" else "",
         round(_f(p.get("unit_cost")), 2) if p["source"] != "estoque" else 0)
        for p in parts
    )


def apply_parts(repo, maintenance: EquipmentMaintenance, parts: list[dict], *, farm_id: int | None) -> None:
    """Grava as peças e dá baixa no estoque quando a manutenção começou ou foi feita (sem commit).

    Se nada mudou nas peças nem na situação, não mexe no estoque.
    """
    from app.services.forms import create_manual_stock_output

    db = repo.db
    deduct = maintenance.status in STOCK_STATUSES
    current = [{"source": p.source, "input_id": p.input_id, "quantity": _f(p.quantity), "unit": p.unit,
                "description": p.description, "unit_cost": _f(p.unit_cost)} for p in maintenance.parts or []]
    has_outputs = any(p.stock_output_id for p in maintenance.parts or [])
    stock_parts = any(p["source"] == "estoque" for p in parts)
    if _signature(current) == _signature(parts) and (has_outputs == (deduct and stock_parts)):
        maintenance.parts_cost = round(sum(_f(p.total_cost) for p in maintenance.parts), 2) if maintenance.parts else maintenance.parts_cost
        return
    if deduct or has_outputs:
        lock_stock(db, [p["input_id"] for p in parts if p["source"] == "estoque"] + [p.input_id for p in maintenance.parts or [] if p.stock_output_id])
    restore_parts(db, maintenance)
    maintenance.parts.clear()
    db.flush()
    asset_name = maintenance.asset.name if maintenance.asset else "máquina"
    total = 0.0
    for p in parts:
        if p["source"] == "estoque":
            from app.models.input_catalog import InputCatalog

            catalog = db.get(InputCatalog, p["input_id"])
            if not catalog:
                raise ValueError("Uma das peças do estoque não foi encontrada.")
            name = catalog.name
            output = None
            if deduct:
                output = create_manual_stock_output(repo, {
                    "input_id": p["input_id"], "quantity": p["quantity"], "unit": p["unit"], "farm_id": farm_id,
                    "movement_date": maintenance.maintenance_date.isoformat(), "origin": "manutencao",
                    "notes": f"Manutenção: {maintenance.description} — {asset_name}",
                }, commit=False, farm_stock_only=True)
                unit_cost, line_total = _f(output.unit_cost), _f(output.total_cost)
            else:
                opts = {(o["input_id"], o["unit"]): o for o in stock_options(db, farm_id, maintenance.maintenance_date)}
                unit_cost = _f((opts.get((p["input_id"], p["unit"])) or {}).get("unit_cost"))
                line_total = round(unit_cost * p["quantity"], 2)
            part = EquipmentMaintenancePart(source="estoque", input_id=p["input_id"], stock_output_id=output.id if output else None,
                                            description=name, quantity=p["quantity"], unit=p["unit"],
                                            unit_cost=round(unit_cost, 4), total_cost=round(line_total, 2))
        else:
            line_total = round(p["quantity"] * p["unit_cost"], 2)
            part = EquipmentMaintenancePart(source="fora", description=p["description"], quantity=p["quantity"], unit=p["unit"],
                                            unit_cost=p["unit_cost"], total_cost=line_total)
        total += line_total
        maintenance.parts.append(part)
    maintenance.parts_cost = round(total, 2) if parts else None
    db.flush()


# ---------------------------------------------------------------- situação

def _plan_soon(plan) -> tuple[int, float]:
    days = plan.warn_days if plan and plan.warn_days else DUE_SOON_DAYS
    hours = _f(plan.warn_hours) if plan and plan.warn_hours else DUE_SOON_HOURS
    return days, hours


def due_by_meter_only(m: EquipmentMaintenance) -> bool:
    """Revisão de plano só por horas ou km, sem data marcada por alguém: vence pela leitura, nunca pelo calendário.

    `maintenance_date` é obrigatória no banco e, nesse caso, só guarda o dia em que a revisão foi agendada.
    """
    plan = m.plan
    return bool(m.status == "agendada" and plan and plan.interval_hours and not plan.interval_days
                and m.next_due_date is None and plan.next_due_date is None)


def situation(m: EquipmentMaintenance, meter: float, unit: str, today: date) -> dict:
    status = m.status or "agendada"
    if status == "concluida":
        return {"bucket": "done", "when": "Feita", "tone": "ok"}
    if status == "cancelada":
        return {"bucket": "cancel", "when": "Cancelada", "tone": "gray"}
    if status == "em_andamento":
        return {"bucket": "doing", "when": f"Desde {br_date(m.maintenance_date)}", "tone": "blue"}
    warn_days, warn_hours = _plan_soon(m.plan)
    days_left = (m.maintenance_date - today).days if m.maintenance_date and not due_by_meter_only(m) else None
    due_meter = _f(m.next_due_hours) if m.next_due_hours else None
    meter_left = round(due_meter - meter, 1) if due_meter and meter else None
    if meter_left is not None and meter_left < 0:
        return {"bucket": "late", "when": f"Passou {br_number(abs(meter_left))} {unit}", "tone": "red"}
    if days_left is not None and days_left < 0:
        n = abs(days_left)
        return {"bucket": "late", "when": f"Venceu há {n} dia{'s' if n != 1 else ''}", "tone": "red"}
    if meter_left is not None and meter_left <= warn_hours:
        return {"bucket": "soon", "when": f"Em {br_number(meter_left)} {unit}", "tone": "amber"}
    if days_left is not None and days_left <= max(warn_days, 30):
        when = "Hoje" if days_left == 0 else ("Amanhã" if days_left == 1 else f"Em {days_left} dias")
        return {"bucket": "soon", "when": when, "tone": "amber"}
    if days_left is None and meter_left is not None:
        return {"bucket": "todo", "when": f"Em {br_number(meter_left)} {unit}", "tone": "gray"}
    return {"bucket": "todo", "when": f"Em {days_left} dias" if days_left is not None else "Sem data", "tone": "gray"}


def _part_row(p: EquipmentMaintenancePart) -> dict:
    return {
        "source": p.source, "input_id": p.input_id, "description": p.description,
        "quantity": _f(p.quantity), "unit": p.unit or "", "unit_cost": _f(p.unit_cost),
        "qty_label": f"{br_number(_f(p.quantity), 2 if _f(p.quantity) % 1 else 0)} {p.unit or ''}".strip(),
        "total": _f(p.total_cost), "total_label": br_money(_f(p.total_cost)) if p.total_cost is not None else "—",
        "out": bool(p.stock_output_id),
    }


def build_board(db, *, assets, maintenances, plans, today: date, since: date | None) -> dict:
    cards = {c["id"]: c for c in _ih.build_machines(db, assets, maintenances, plans, today, since)}
    asset_by_id = {a.id: a for a in assets}
    by_asset = defaultdict(list)
    for m in maintenances:
        by_asset[m.asset_id].append(m)

    rows = []
    for m in maintenances:
        asset = asset_by_id.get(m.asset_id) or m.asset
        if not asset:
            continue
        card = cards.get(asset.id) or {}
        unit = card.get("meter_unit") or _ih.meter_unit_for(asset)
        meter = _f(card.get("meter"))
        sit = situation(m, meter, unit, today)
        parts = [_part_row(p) for p in m.parts or []]
        cost = total_cost(m)
        tx = m.finance_transaction
        fin = None
        if tx and not tx.is_reversed:
            fin = {"amount": br_money(_f(tx.amount)), "label": "Conta a pagar no Financeiro",
                   "link": "/gestao-financeira/contas?finance_tab=payables"}
        history = [
            {"date": br_date(h.maintenance_date), "service": h.description, "type": TYPE_LABELS.get(h.maintenance_type, "Manutenção"),
             "cost": br_money(total_cost(h)) if total_cost(h) else "—",
             "meter": f"{br_number(_f(h.meter_reading_hours))} {unit}" if h.meter_reading_hours else ""}
            for h in sorted(by_asset.get(asset.id, []), key=lambda x: (x.maintenance_date, x.id), reverse=True)
            if h.id != m.id and h.status == "concluida"
        ][:6]
        who = m.supplier_name or m.responsible_name or ""
        rows.append({
            "id": m.id, "asset_id": asset.id, "asset": asset.name,
            "asset_sub": " · ".join(x for x in (asset.category, card.get("meter_label") if meter else "") if x),
            "type": m.maintenance_type, "type_label": TYPE_LABELS.get(m.maintenance_type, "Manutenção"),
            "status": m.status, "status_label": STATUS_LABELS.get(m.status, m.status),
            "bucket": sit["bucket"], "when": sit["when"], "tone": sit["tone"],
            "date": m.maintenance_date.isoformat() if m.maintenance_date and not due_by_meter_only(m) else "",
            "date_label": "" if due_by_meter_only(m) else br_date(m.maintenance_date),
            "service": m.description, "who": who, "contact": m.supplier_contact or "",
            "responsible": m.responsible_name or "", "supplier": m.supplier_name or "",
            "meter": f"{br_number(_f(m.meter_reading_hours))} {unit}" if m.meter_reading_hours else "",
            "due": " ou ".join(x for x in (
                f"{br_number(_f(m.next_due_hours))} {unit}" if m.next_due_hours else "",
                br_date(m.next_due_date) if m.next_due_date and m.status != "concluida" else "") if x),
            "unit": unit, "machine_meter": card.get("meter_label") or "—",
            "cost": cost, "cost_label": br_money(cost) if cost else "—",
            "service_cost": br_money(_f(m.service_cost)) if m.service_cost else "—",
            "parts": parts, "parts_stock": sum(1 for p in parts if p["source"] == "estoque"),
            "payable": br_money(payable_amount(m)), "fin": fin,
            "plan": m.plan.description if m.plan else "", "plan_id": m.plan_id,
            "stopped": bool(m.machine_stopped), "notes": m.notes or "",
            "attachments": [{"id": a.id, "name": a.filename} for a in m.attachments or []],
            "history": history,
            "search": " ".join(x for x in (asset.name, m.description, m.supplier_name, m.responsible_name,
                                            " ".join(p["description"] for p in parts)) if x).lower(),
        })
    order = {"late": 0, "doing": 1, "soon": 2, "todo": 3, "done": 4, "cancel": 5}
    rows.sort(key=lambda r: (order[r["bucket"]], r["date"] if r["bucket"] not in {"done", "cancel"} else "", r["date"]), reverse=False)
    # Feitas e canceladas: as mais recentes primeiro.
    open_rows = [r for r in rows if r["bucket"] not in {"done", "cancel"}]
    closed = sorted([r for r in rows if r["bucket"] in {"done", "cancel"}], key=lambda r: r["date"], reverse=True)
    rows = open_rows + closed

    counts = defaultdict(int)
    for r in rows:
        counts[r["bucket"]] += 1
    in_season = [m for m in maintenances if m.status != "cancelada" and (since is None or (m.maintenance_date and m.maintenance_date >= since))
                 and m.status == "concluida"]
    spent = sum(total_cost(m) for m in in_season)
    prev = sum(total_cost(m) for m in in_season if m.maintenance_type in {"preventiva", "inspecao"})
    stopped = [a for a in assets if a.status == "em_manutencao"]
    summary = {
        "late": counts["late"], "soon": counts["soon"], "doing": counts["doing"],
        "todo": counts["late"] + counts["soon"] + counts["doing"] + counts["todo"],
        "done": counts["done"], "all": len(rows),
        "stopped": len(stopped), "stopped_names": ", ".join(a.name for a in stopped[:3]),
        "spent": br_money(spent), "spent_raw": round(spent, 2),
        "prev_pct": round(prev / spent * 100) if spent else 0,
        "late_names": ", ".join(dict.fromkeys(r["asset"] for r in rows if r["bucket"] == "late")),
    }
    machines = [
        {"id": c["id"], "name": c["name"], "category": c["category"] or "", "meter": c["meter"], "unit": c["meter_unit"],
         "meter_label": c["meter_label"], "status": c["status_label"],
         "next": ({"when": c["next"]["when"], "tone": c["next"]["tone"], "description": c["next"]["description"]} if c["next"] else None),
         "group": _group(asset_by_id[c["id"]])}
        for c in cards.values() if (asset_by_id.get(c["id"]) and asset_by_id[c["id"]].status != "baixado")
    ]
    rank = {"red": 0, "amber": 1, "green": 2}
    machines.sort(key=lambda x: (rank.get((x["next"] or {}).get("tone"), 3), x["name"].lower()))
    return {"rows": rows, "summary": summary, "machines": machines}


GROUPS = [("all", "Todas"), ("maq", "Máquinas"), ("impl", "Implementos"), ("vei", "Veículos"), ("out", "Outros")]


def _group(asset) -> str:
    category = asset.category or ""
    if category == "Veículo":
        return "vei"
    if category == "Máquina":
        return "impl" if (asset.subtype or "") in _ih.IMPLEMENT_SUBTYPES else "maq"
    return "out"


# ---------------------------------------------------------------- planos

def plan_default_parts(plan) -> list[dict]:
    try:
        items = json.loads(plan.default_parts or "[]") if plan else []
    except (TypeError, ValueError):
        return []
    return [i for i in items if isinstance(i, dict)]


def build_plans(db, *, assets, maintenances, plans, today: date) -> list[dict]:
    cards = {c["id"]: c for c in _ih.build_machines(db, assets, maintenances, [p for p in plans], today, None)}
    asset_by_id = {a.id: a for a in assets}
    groups: dict[int, dict] = {}
    for plan in plans:
        asset = asset_by_id.get(plan.asset_id)
        if not asset:
            continue
        card = cards.get(asset.id) or {}
        unit = card.get("meter_unit") or _ih.meter_unit_for(asset)
        meter = _f(card.get("meter"))
        st = _ih._plan_status(plan, meter, today, unit) if plan.is_active else None
        group = groups.setdefault(asset.id, {"asset_id": asset.id, "name": asset.name, "meter": card.get("meter_label") or "—",
                                             "plans": [], "worst": 3})
        rule = []
        if plan.interval_hours:
            rule.append(f"a cada {br_number(_f(plan.interval_hours))} {unit}")
        if plan.interval_days:
            rule.append(f"a cada {plan.interval_days} dias")
        tone = st["tone"] if st else "gray"
        group["worst"] = min(group["worst"], {"red": 0, "amber": 1, "green": 2}.get(tone, 3))
        parts = plan_default_parts(plan)
        group["plans"].append({
            "id": plan.id, "description": plan.description, "rule": " ou ".join(rule) or "sem intervalo",
            "who": plan.supplier_name or plan.responsible_name or "",
            "parts": " · ".join(f"{p.get('description', '')} {br_number(_f(p.get('quantity')), 2 if _f(p.get('quantity')) % 1 else 0)} {p.get('unit', '')}".strip() for p in parts),
            "active": plan.is_active, "tone": tone, "pct": st["pct"] if st else 0,
            "when": st["when"] if st else "Pausado",
            "next": " ou ".join(x for x in (f"{br_number(_f(plan.next_due_hours))} {unit}" if plan.next_due_hours else "",
                                              br_date(plan.next_due_date)) if x),
            "unit": unit, "type": plan.maintenance_type,
            "edit": {"asset_id": asset.id, "description": plan.description, "maintenance_type": plan.maintenance_type,
                     "interval_days": plan.interval_days or "", "interval_hours": _f(plan.interval_hours) or "",
                     "next_due_date": plan.next_due_date.isoformat() if plan.next_due_date else "",
                     "next_due_hours": _f(plan.next_due_hours) or "", "warn_days": plan.warn_days or "",
                     "warn_hours": _f(plan.warn_hours) or "", "supplier_name": plan.supplier_name or "",
                     "responsible_name": plan.responsible_name or "", "notes": plan.notes or "", "parts": parts},
        })
    out = list(groups.values())
    for g in out:
        g["plans"].sort(key=lambda p: (not p["active"], {"red": 0, "amber": 1, "green": 2}.get(p["tone"], 3)))
        active = [p for p in g["plans"] if p["active"]]
        g["summary"] = f"{len(g['plans'])} plano{'s' if len(g['plans']) != 1 else ''}"
        g["pill"] = (active[0]["when"] if active else "Pausado")
        g["tone"] = active[0]["tone"] if active else "gray"
        g["paused"] = not active
    out.sort(key=lambda g: (g["worst"], g["name"].lower()))
    return out


def next_from_plan_preview(plan, done_on: date, meter: float | None) -> dict:
    due_date = done_on + timedelta(days=plan.interval_days) if plan.interval_days else None
    due_meter = (meter + _f(plan.interval_hours)) if (meter and plan.interval_hours) else None
    return {"date": due_date, "meter": due_meter}


# ---------------------------------------------------------------- execução (web e app)

def create_next_from_plan(db, maintenance: EquipmentMaintenance) -> EquipmentMaintenance | None:
    """Manutenção de plano concluída: agenda a próxima (sem commit)."""
    plan = maintenance.plan
    if not plan or not plan.is_active:
        return None

    existing = (
        db.query(EquipmentMaintenance)
        .filter(
            EquipmentMaintenance.plan_id == plan.id,
            EquipmentMaintenance.id != maintenance.id,
            EquipmentMaintenance.status.in_(["agendada", "em_andamento"]),
        )
        .first()
    )
    if existing:
        return existing

    if plan.interval_days:
        due_date = maintenance.maintenance_date + timedelta(days=plan.interval_days)
    elif plan.interval_hours:
        due_date = None  # só por horas ou km: a próxima vence pela leitura
    else:
        due_date = plan.next_due_date or maintenance.maintenance_date
    current_hours = float(maintenance.meter_reading_hours) if maintenance.meter_reading_hours is not None else None
    if current_hours is None and plan.interval_hours:
        # Concluída sem leitura: conta a partir da última conhecida até aquele dia.
        known = [value for day, value in _ih._meter_points(db, maintenance.asset) if day <= maintenance.maintenance_date]
        current_hours = max(known + [_f(maintenance.asset.initial_meter)]) or None
    due_hours = (
        current_hours + float(plan.interval_hours)
        if current_hours is not None and plan.interval_hours is not None
        else plan.next_due_hours
    )
    plan.next_due_date = due_date
    plan.next_due_hours = due_hours
    next_maintenance = EquipmentMaintenance(
        asset_id=plan.asset_id,
        plan_id=plan.id,
        maintenance_date=due_date or maintenance.maintenance_date,
        maintenance_type=plan.maintenance_type,
        status="agendada",
        description=plan.description,
        responsible_name=plan.responsible_name,
        supplier_name=plan.supplier_name,
        next_due_date=due_date,
        next_due_hours=due_hours,
        notes=plan.notes,
    )
    db.add_all([plan, next_maintenance])
    return next_maintenance


def sync_asset_status(db, maintenance: EquipmentMaintenance, asset) -> None:
    """Máquina parada fica "em manutenção" até concluir; se não parou, continua trabalhando (sem commit)."""
    if maintenance.status == "em_andamento":
        if maintenance.machine_stopped and asset.status == "ativo":
            asset.status = "em_manutencao"
    elif maintenance.status in {"concluida", "cancelada"} and asset.status == "em_manutencao":
        other_open = db.query(EquipmentMaintenance.id).filter(
            EquipmentMaintenance.asset_id == asset.id, EquipmentMaintenance.status == "em_andamento",
            EquipmentMaintenance.id != (maintenance.id or 0)).first()
        if not other_open:
            asset.status = "ativo"
    db.add(asset)


def release_asset_on_delete(db, maintenance: EquipmentMaintenance) -> None:
    """Ao excluir a manutenção que parou a máquina, ela volta a trabalhar (se nada mais a segura). Sem commit."""
    asset = maintenance.asset
    if asset is None or maintenance.status != "em_andamento" or not maintenance.machine_stopped:
        return
    maintenance.status = "cancelada"
    sync_asset_status(db, maintenance, asset)


def mark_operational(db, asset) -> None:
    """Volta a máquina para "em uso" pela mão do usuário. Manutenções abertas continuam na lista. Sem commit."""
    if asset.status != "em_manutencao":
        raise ValueError("Esta máquina já está em uso.")
    asset.status = "ativo"
    db.add(asset)


def reschedule(db, maintenance: EquipmentMaintenance, day: date) -> None:
    """Muda a data de uma manutenção ainda não feita (sem commit)."""
    maintenance.maintenance_date = day
    if maintenance.status == "agendada":
        maintenance.next_due_date = day
        if maintenance.plan:
            maintenance.plan.next_due_date = day
            db.add(maintenance.plan)
    db.add(maintenance)
