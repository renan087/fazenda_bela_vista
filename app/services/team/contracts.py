"""Empreitas com medição.

A empreita guarda como paga (por medida — hectare, metro, pé, cova, saco — ou valor fechado medido
em %), onde e quem recebe (o empreiteiro ou cada pessoa pelo que fez). Cada medição gera
apontamentos do tipo ``empreita`` (com o valor da época), que entram no acerto e no custo do talhão
como qualquer outro dia. A medição pode ser desfeita enquanto não for acertada.

Abrir, editar e cancelar empreita mexe com valores: pede ``values``. Medir pede só ``write``
(o encarregado mede; o valor sai da tabela da empreita, sem ele ver R$).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

from sqlalchemy.orm import Session

from app.core.timezone import app_now, today_in_app_timezone
from app.models import Plot
from app.models.team import (
    LaborAllocation, LaborContract, LaborEntry, LaborMeasurement, LaborService, LaborSettlement, TeamWorker, TeamWorkerFarm,
)
from app.services.team import allocation as alloc
from app.services.team.access import TeamAccess, money_or_none, require
from app.services.team.entries import season_for

UNITS = {  # chave: (nome, singular curto, plural curto)
    "ha": ("Hectare", "ha", "ha"),
    "m": ("Metro", "m", "m"),
    "pe": ("Pé de café", "pé", "pés"),
    "cova": ("Cova", "cova", "covas"),
    "saco": ("Saco", "saco", "sacos"),
}
PCT = "%"
MAX_QTY = 10_000_000
MAX_MONEY = 100_000_000


class OverPlan(ValueError):
    """Medição passa do previsto: precisa da confirmação de quem mede."""

    def __init__(self, message: str, after: float):
        super().__init__(message)
        self.after = after


@dataclass
class ContractData:
    name: str
    service_id: int | None
    receiver: str  # empreiteiro | pessoas
    contractor_worker_id: int | None = None
    worker_ids: list[int] = field(default_factory=list)
    plot_ids: list[int] = field(default_factory=list)
    pay_mode: str = "medida"  # medida | fechado
    unit: str | None = "ha"
    unit_price: float | None = None
    planned_quantity: float | None = None
    total_amount: float | None = None  # valor fechado
    start_date: date | None = None
    notes: str = ""


def _ids(text: str | None) -> list[int]:
    return [int(x) for x in (text or "").split(",") if x.strip().isdigit()]


def _join(ids) -> str:
    return ",".join(str(int(i)) for i in dict.fromkeys(ids))


def _num(v: float, max_dec: int, min_dec: int) -> str:
    txt = f"{v:,.{max_dec}f}"
    if max_dec:
        whole, dec = txt.split(".")
        dec = dec.rstrip("0").ljust(min_dec, "0")
        txt = whole + ("." + dec if dec else "")
    return txt.replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_qty(value: float, unit: str | None) -> str:
    v = float(value or 0)
    if unit == PCT:
        return _num(v, 1, 0) + "%"
    short = UNITS.get(unit or "", ("", unit or "", unit or ""))
    txt = _num(v, 2, 1) if unit == "ha" else _num(v, 2, 0)
    return f"{txt} {short[1] if abs(v - 1) < 1e-9 else short[2]}".strip()


def _get(db: Session, organization_id: int, contract_id: int) -> LaborContract:
    c = db.get(LaborContract, contract_id)
    if not c or c.organization_id != organization_id:
        raise ValueError("Empreita não encontrada. Atualize a página.")
    return c


def _active_measurements(db: Session, contract_id: int) -> list[LaborMeasurement]:
    return (
        db.query(LaborMeasurement)
        .filter(LaborMeasurement.contract_id == contract_id, LaborMeasurement.status == "ativa")
        .order_by(LaborMeasurement.measure_date, LaborMeasurement.id)
        .all()
    )


def done_quantity(db: Session, contract_id: int) -> float:
    return round(sum(float(m.quantity) for m in _active_measurements(db, contract_id)), 3)


def unit_value(c: LaborContract) -> float:
    """Valor de uma unidade medida (no valor fechado, 1%)."""
    if c.pay_mode == "fechado":
        return round(float(c.total_amount or 0) / 100, 6)
    return float(c.unit_price or 0)


def _validate(db: Session, organization_id: int, farm_id: int, d: ContractData) -> tuple[LaborService | None, list[TeamWorker]]:
    name = (d.name or "").strip()
    if not name:
        raise ValueError("Dê um nome para a empreita (ex.: Arruação · Talhão 5).")
    if len(name) > 160:
        raise ValueError("Nome muito longo: use até 160 letras.")
    svc = None
    if d.service_id:
        svc = db.get(LaborService, d.service_id)
        if not svc or svc.organization_id != organization_id:
            raise ValueError("Serviço não encontrado. Atualize a página.")
    if d.receiver not in ("empreiteiro", "pessoas"):
        raise ValueError("Escolha quem recebe.")
    ids = [d.contractor_worker_id] if d.receiver == "empreiteiro" else list(dict.fromkeys(d.worker_ids))
    ids = [i for i in ids if i]
    if not ids:
        raise ValueError("Escolha o empreiteiro." if d.receiver == "empreiteiro" else "Escolha quem vai fazer a empreita.")
    people = db.query(TeamWorker).filter(TeamWorker.id.in_(ids), TeamWorker.organization_id == organization_id).all()
    if len(people) != len(ids):
        raise ValueError("Uma das pessoas não foi encontrada. Atualize a página.")
    inactive = [w.display_name for w in people if not w.is_active]
    if inactive:
        raise ValueError(f"{inactive[0]} está inativo. Reative a pessoa antes.")
    if d.plot_ids:
        found = {p.id for p in db.query(Plot.id).filter(Plot.id.in_(d.plot_ids), Plot.farm_id == farm_id)}
        if found != set(d.plot_ids):
            raise ValueError("Um dos talhões não é desta fazenda.")
    if d.pay_mode == "medida":
        if d.unit not in UNITS:
            raise ValueError("Escolha a medida (hectare, metro, pé, cova ou saco).")
        if not d.unit_price or not 0 < float(d.unit_price) <= MAX_MONEY:
            raise ValueError("Informe o valor por medida.")
        if not d.planned_quantity or not 0 < float(d.planned_quantity) <= MAX_QTY:
            raise ValueError("Informe quanto está previsto (ex.: 6 ha).")
    elif d.pay_mode == "fechado":
        if not d.total_amount or not 0 < float(d.total_amount) <= MAX_MONEY:
            raise ValueError("Informe o valor fechado da empreita.")
    else:
        raise ValueError("Escolha como a empreita é paga.")
    return svc, people


def preview_contract(db: Session, access: TeamAccess, organization_id: int, farm_id: int, d: ContractData) -> dict:
    require(access, "write", "values")
    svc, people = _validate(db, organization_id, farm_id, d)
    total = float(d.total_amount) if d.pay_mode == "fechado" else round(float(d.unit_price) * float(d.planned_quantity), 2)
    plots = db.query(Plot).filter(Plot.id.in_(d.plot_ids)).all() if d.plot_ids else []
    return {
        "name": d.name.strip(), "service": svc.name if svc else None, "total": round(total, 2),
        "who": ", ".join(w.display_name for w in people),
        "plots": ", ".join(p.name for p in plots) or "Geral da fazenda",
    }


def save_contract(
    db: Session, access: TeamAccess, organization_id: int, farm_id: int, d: ContractData, *,
    contract_id: int | None = None, user_id: int | None = None,
) -> LaborContract:
    require(access, "write", "values")
    _validate(db, organization_id, farm_id, d)
    now = app_now()
    if contract_id:
        c = _get(db, organization_id, contract_id)
        if c.farm_id != farm_id:
            raise ValueError("Esta empreita é de outra fazenda.")
        if c.status == "cancelada":
            raise ValueError("Empreita cancelada não pode ser editada.")
        measured = _active_measurements(db, c.id)
        if measured:
            receiver = "empreiteiro" if c.mode == "global" else "pessoas"
            same_people = (c.contractor_worker_id == d.contractor_worker_id) if receiver == "empreiteiro" else set(_ids(c.worker_ids)) <= set(d.worker_ids)
            changed = (
                d.pay_mode != c.pay_mode or d.receiver != receiver or not same_people
                or (d.pay_mode == "medida" and (d.unit != c.unit or abs(float(d.unit_price) - float(c.unit_price or 0)) > 0.0001))
                or (d.pay_mode == "fechado" and abs(float(d.total_amount) - float(c.total_amount or 0)) > 0.005)
            )
            if changed:
                raise ValueError("Esta empreita já tem medição: o valor, a medida e quem recebe não mudam mais. "
                                 "Para mudar, desfaça as medições ainda não acertadas ou abra outra empreita.")
            if d.pay_mode == "medida" and float(d.planned_quantity) + 1e-9 < done_quantity(db, c.id):
                raise ValueError("O previsto não pode ficar menor que o já medido.")
    else:
        c = LaborContract(organization_id=organization_id, farm_id=farm_id, status="aberta", created_at=now, created_by_user_id=user_id)
        db.add(c)
    c.name = d.name.strip()
    c.service_id = d.service_id
    c.mode = "global" if d.receiver == "empreiteiro" else "individual"
    c.contractor_worker_id = d.contractor_worker_id if d.receiver == "empreiteiro" else None
    c.worker_ids = _join(d.worker_ids) if d.receiver == "pessoas" else ""
    c.plot_ids = _join(d.plot_ids)
    c.pay_mode = d.pay_mode
    if d.pay_mode == "medida":
        c.unit, c.unit_price, c.planned_quantity = d.unit, float(d.unit_price), float(d.planned_quantity)
        c.total_amount = round(float(d.unit_price) * float(d.planned_quantity), 2)
    else:
        c.unit, c.unit_price, c.planned_quantity = PCT, None, 100
        c.total_amount = round(float(d.total_amount), 2)
    c.start_date = d.start_date
    c.notes = (d.notes or "").strip()[:2000] or None
    c.updated_at = now
    db.flush()
    return c


def set_status(db: Session, access: TeamAccess, organization_id: int, contract_id: int, status: str) -> LaborContract:
    c = _get(db, organization_id, contract_id)
    if status in ("concluida", "aberta"):
        require(access, "write")
        if c.status == "cancelada":
            raise ValueError("Empreita cancelada não pode ser reaberta.")
    elif status == "cancelada":
        require(access, "write", "values")
        if _active_measurements(db, c.id):
            raise ValueError("Esta empreita tem medições. Desfaça as medições antes de cancelar, ou marque como concluída.")
    else:
        raise ValueError("Situação inválida.")
    c.status = status
    c.updated_at = app_now()
    db.flush()
    return c


def _targets(db: Session, c: LaborContract) -> tuple[list[alloc.Target], str]:
    ids = _ids(c.plot_ids)
    plots = db.query(Plot).filter(Plot.id.in_(ids)).all() if ids else []
    if not plots:
        return [alloc.Target(None)], "igual"
    targets = [alloc.Target(p.id, area=float(p.area_hectares or 0)) for p in plots]
    return targets, ("area" if len(targets) > 1 and all(t.area > 0 for t in targets) else "igual")


def measure(
    db: Session, access: TeamAccess, organization_id: int, farm_id: int, contract_id: int, *,
    day: date, quantity: float | None = None, per_person: dict[int, float] | None = None,
    measured_by: str = "", notes: str = "", confirm_over: bool = False, user_id: int | None = None,
    preview: bool = False,
) -> dict:
    """Mede a empreita. Com preview=True só calcula (nada é gravado)."""
    require(access, "write")
    c = _get(db, organization_id, contract_id)
    if c.farm_id != farm_id:
        raise ValueError("Esta empreita é de outra fazenda.")
    if c.status != "aberta":
        raise ValueError("Só dá para medir empreita aberta. Reabra a empreita para medir de novo.")
    if day > today_in_app_timezone():
        raise ValueError("A medição não pode ser de um dia que ainda não chegou.")
    if c.mode == "global":
        who = [c.contractor_worker_id]
        try:
            q = float(quantity or 0)
        except (TypeError, ValueError):
            raise ValueError("Confira a quantidade medida.") from None
        parts = {c.contractor_worker_id: q}
    else:
        allowed = set(_ids(c.worker_ids))
        parts = {}
        for wid, v in (per_person or {}).items():
            try:
                wid, v = int(wid), float(v or 0)
            except (TypeError, ValueError):
                raise ValueError("Confira as quantidades de cada pessoa.") from None
            if v:
                if wid not in allowed:
                    raise ValueError("Uma das pessoas não faz parte desta empreita.")
                parts[wid] = v
        who = list(parts)
    if any(v < 0 for v in parts.values()):
        raise ValueError("A quantidade não pode ser negativa.")
    total_q = round(sum(parts.values()), 3)
    if total_q <= 0:
        raise ValueError("Informe quanto ficou pronto." if c.mode == "global" else "Informe quanto cada pessoa fez.")
    if total_q > MAX_QTY:
        raise ValueError("Confira a quantidade medida.")
    workers = {w.id: w for w in db.query(TeamWorker).filter(TeamWorker.id.in_(who), TeamWorker.organization_id == organization_id)}
    if len(workers) != len(set(who)):
        raise ValueError("Uma das pessoas não foi encontrada. Atualize a página.")
    before = done_quantity(db, c.id)
    after = round(before + total_q, 3)
    plan = float(c.planned_quantity or 0)
    if c.pay_mode == "fechado" and after > 100 + 1e-9:
        raise ValueError(f"No valor fechado a medição vai até 100%. Já foram medidos {fmt_qty(before, PCT)}.")
    over = c.pay_mode == "medida" and after > plan + 1e-9
    uv = unit_value(c)
    lines = [(workers[wid], q, round(uv * q, 2)) for wid, q in parts.items()]
    amount = round(sum(a for _, _, a in lines), 2)
    result = {
        "before": before, "after": after, "plan": plan, "over": over, "quantity": total_q,
        "amount": money_or_none(access, amount),
        "people": [{"worker_id": w.id, "name": w.display_name, "quantity": q, "amount": money_or_none(access, a)} for w, q, a in lines],
    }
    if preview:
        return result
    if over and not confirm_over:
        raise OverPlan(f"Passa {fmt_qty(after - plan, c.unit)} do previsto. Confirme para salvar.", after)
    now = app_now()
    m = LaborMeasurement(
        organization_id=organization_id, farm_id=farm_id, contract_id=c.id, measure_date=day, quantity=total_q,
        amount=amount, measured_by=(measured_by or "").strip()[:120] or None, notes=(notes or "").strip()[:2000] or None,
        status="ativa", created_by_user_id=user_id, created_at=now,
    )
    db.add(m)
    db.flush()
    targets, method = _targets(db, c)
    season_id = season_for(db, farm_id, day)
    short = UNITS.get(c.unit or "", ("", "%", "%"))[1] if c.unit != PCT else "%"
    for w, q, a in lines:
        if not db.query(TeamWorkerFarm).filter_by(worker_id=w.id, farm_id=farm_id).first():
            db.add(TeamWorkerFarm(worker_id=w.id, farm_id=farm_id))
        entry = LaborEntry(
            organization_id=organization_id, farm_id=farm_id, season_id=season_id, work_date=day, worker_id=w.id,
            service_id=c.service_id, kind="empreita", quantity=q, unit_label=short, unit_value=round(uv, 4), amount=a,
            allocation_method=method if len(targets) > 1 else None, status="apontado", contract_id=c.id,
            measurement_id=m.id, notes=c.name, created_by_user_id=user_id, created_at=now, updated_at=now,
        )
        entry.allocations = [LaborAllocation(plot_id=pid, amount=v) for pid, v in alloc.split(a, targets, method)] if a else [
            LaborAllocation(plot_id=targets[0].plot_id, amount=0)]
        db.add(entry)
    if over:
        c.planned_quantity = after
        c.total_amount = round(float(c.unit_price or 0) * after, 2)
    if c.pay_mode == "fechado" and after >= 100 - 1e-9 or (c.pay_mode == "medida" and after >= float(c.planned_quantity) - 1e-9):
        result["complete"] = True
    c.updated_at = now
    db.flush()
    result["id"] = m.id
    return result


def cancel_measurement(db: Session, access: TeamAccess, organization_id: int, measurement_id: int) -> LaborMeasurement:
    require(access, "write")
    m = db.get(LaborMeasurement, measurement_id)
    if not m or m.organization_id != organization_id:
        raise ValueError("Medição não encontrada. Atualize a página.")
    if m.status != "ativa":
        raise ValueError("Esta medição já foi desfeita.")
    rows = db.query(LaborEntry).filter(LaborEntry.measurement_id == m.id).all()
    if any(e.status == "acertado" for e in rows):
        raise ValueError("Esta medição já entrou num acerto. Para desfazer, cancele o acerto antes.")
    now = app_now()
    for e in rows:
        e.status = "cancelado"
        e.updated_at = now
    m.status = "cancelada"
    m.cancelled_at = now
    db.flush()
    return m


def contracts_state(db: Session, access: TeamAccess, farm_id: int) -> list[dict]:
    """Empreitas da fazenda para a tela (valores só com a permissão de valores)."""
    mo = lambda v: money_or_none(access, v)  # noqa: E731
    contracts = (
        db.query(LaborContract).filter(LaborContract.farm_id == farm_id)
        .order_by(LaborContract.status != "aberta", LaborContract.start_date.desc().nullslast(), LaborContract.id.desc()).all()
    )
    if not contracts:
        return []
    ids = [c.id for c in contracts]
    meas = db.query(LaborMeasurement).filter(LaborMeasurement.contract_id.in_(ids)).order_by(
        LaborMeasurement.measure_date.desc(), LaborMeasurement.id.desc()).all()
    entries = db.query(LaborEntry).filter(LaborEntry.contract_id.in_(ids), LaborEntry.measurement_id.isnot(None)).all()
    by_m: dict[int, list[LaborEntry]] = {}
    for e in entries:
        by_m.setdefault(e.measurement_id, []).append(e)
    settle_ids = {e.settlement_id for e in entries if e.settlement_id}
    settled_on = {s.id: s.period_end for s in db.query(LaborSettlement).filter(LaborSettlement.id.in_(settle_ids))} if settle_ids else {}
    plot_names = {p.id: p.name for p in db.query(Plot).filter(Plot.farm_id == farm_id)}
    people = {w.id: w for w in db.query(TeamWorker).filter(TeamWorker.id.in_(
        {i for c in contracts for i in _ids(c.worker_ids)} | {c.contractor_worker_id for c in contracts if c.contractor_worker_id}))}
    out = []
    for c in contracts:
        rows = []
        paid = due = 0.0
        for m in (x for x in meas if x.contract_id == c.id):
            es = by_m.get(m.id, [])
            settled = [e for e in es if e.status == "acertado"]
            when = max((settled_on.get(e.settlement_id) for e in settled if settled_on.get(e.settlement_id)), default=None)
            state = "cancelada" if m.status != "ativa" else ("acertada" if settled and len(settled) == len(es) else "a_pagar")
            if m.status == "ativa":
                if state == "acertada":
                    paid += float(m.amount)
                else:
                    due += float(m.amount)
            rows.append({
                "id": m.id, "date": m.measure_date.isoformat(), "quantity": float(m.quantity), "qty_txt": fmt_qty(m.quantity, c.unit),
                "amount": mo(m.amount), "by": m.measured_by or "", "notes": m.notes or "", "state": state,
                "settled_on": when.isoformat() if when else None,
                "people": [{"worker_id": e.worker_id, "name": e.worker.display_name if e.worker else "", "quantity": float(e.quantity),
                            "qty_txt": fmt_qty(e.quantity, c.unit), "amount": mo(e.amount)} for e in es] if c.mode == "individual" else [],
            })
        done = round(sum(r["quantity"] for r in rows if r["state"] != "cancelada"), 3)
        plan = float(c.planned_quantity or (100 if c.pay_mode == "fechado" else 0))
        contractor = people.get(c.contractor_worker_id) if c.contractor_worker_id else None
        team = [people[i] for i in _ids(c.worker_ids) if i in people]
        out.append({
            "id": c.id, "name": c.name, "service_id": c.service_id, "service": c.service.name if c.service else "",
            "receiver": "empreiteiro" if c.mode == "global" else "pessoas",
            "contractor": {"id": contractor.id, "name": contractor.display_name} if contractor else None,
            "people": [{"id": w.id, "name": w.display_name} for w in team],
            "pay_mode": c.pay_mode, "unit": c.unit, "unit_name": UNITS.get(c.unit or "", ("%",))[0],
            "unit_price": mo(c.unit_price) if c.pay_mode == "medida" else None, "total": mo(c.total_amount),
            "plan": plan, "plan_txt": fmt_qty(plan, c.unit), "done": done, "done_txt": fmt_qty(done, c.unit),
            "pct": min(100, round(done / plan * 100)) if plan else 0,
            "plot_ids": _ids(c.plot_ids), "plots": [plot_names[i] for i in _ids(c.plot_ids) if i in plot_names],
            "start": c.start_date.isoformat() if c.start_date else None, "status": c.status, "notes": c.notes or "",
            "paid": mo(round(paid, 2)), "due": mo(round(due, 2)), "has_due": due > 0.004, "measurements": rows,
        })
    return out
