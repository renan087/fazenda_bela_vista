"""Pecuária (etapa 2): produtos do gado, aplicações, carência e calendário da sanidade.

- Os produtos são os insumos do estoque (Insumos e máquinas). O jeito de usar no gado (dose fixa ou
  pelo peso, carência de abate, reforço) fica em ``LivestockProduct``, um por insumo na organização.
- Toda aplicação dá baixa no estoque pela rotina de saída manual (lotes mais antigos primeiro), com
  origem "pecuaria", e grava a carência: o animal fica bloqueado para abate até ``withdrawal_until``.
- Calendário: tarefas marcadas (reforço), regras da fazenda (meses do ano) e a brucelose (B19),
  obrigatória nas bezerras de 3 a 8 meses e aplicada pelo veterinário cadastrado.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.input_catalog import InputCatalog
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockHealthRule, LivestockHealthTask, LivestockLot,
                                  LivestockProduct)
from app.repositories.farm import FarmRepository
from app.services import livestock_herd as herd

KINDS = {"vacina": "Vacina", "vermifugo": "Vermífugo", "remedio": "Remédio", "outro": "Outro"}
MONTHS = ("jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez")
# Quantos ml (ou g) cabem em uma unidade do estoque.
PER_UNIT = {"ml": 1, "cc": 1, "l": 1000, "lt": 1000, "litro": 1000, "litros": 1000, "g": 1, "kg": 1000}
STOCK_ORIGIN = "pecuaria"


def _f(value) -> float:
    return float(value or 0)


def dose_unit(stock_unit: str | None) -> str:
    u = (stock_unit or "").strip().lower()
    if u in ("l", "lt", "litro", "litros", "ml", "cc"):
        return "ml"
    if u in ("kg", "g"):
        return "g"
    return u or "un"


def to_stock(amount: float, stock_unit: str | None) -> float:
    return amount / PER_UNIT.get((stock_unit or "").strip().lower(), 1)


def qty_text(value: float, unit: str) -> str:
    return f"{herd.fmt_num(value, 2 if value < 10 and value != int(value) else (1 if value != int(value) else 0))} {unit}"


# ---------------------------------------------------------------- produtos


def _settings(db: Session, organization_id: int) -> dict[int, LivestockProduct]:
    return {p.input_id: p for p in db.query(LivestockProduct).filter(LivestockProduct.organization_id == organization_id).all()}


def stock_products(db: Session, farm: Farm, today: date) -> list[dict]:
    """Insumos com saldo nesta fazenda, com o jeito de usar no gado (quando já configurado)."""
    repo = FarmRepository(db)
    by_input: dict[int, dict] = {}
    for lot in repo.list_purchased_inputs(include_stock_adjustments=True):
        if not lot.input_id or lot.farm_id not in (None, farm.id):
            continue
        cat = lot.input_catalog
        if cat is None or not cat.is_active or cat.organization_id not in (None, farm.organization_id):
            continue
        if lot.expiration_date and lot.expiration_date < today:
            continue
        avail = _f(lot.available_quantity)
        slot = by_input.setdefault(lot.input_id, {"name": cat.name, "units": Counter(), "cost": 0.0, "qty": 0.0, "category": cat.category})
        slot["units"][lot.package_unit] += avail
        slot["cost"] += _f(lot.total_cost)
        slot["qty"] += _f(lot.total_quantity)
    settings = _settings(db, farm.organization_id)
    out = []
    for input_id, slot in by_input.items():
        unit, avail = slot["units"].most_common(1)[0] if slot["units"] else ("un", 0.0)
        p = settings.get(input_id)
        if avail <= 0 and p is None:
            continue
        out.append(product_view(input_id, slot["name"], unit, avail, slot["cost"] / slot["qty"] if slot["qty"] else 0.0, p))
    for input_id, p in settings.items():
        if input_id not in by_input and p.input_catalog is not None:
            out.append(product_view(input_id, p.input_catalog.name, p.input_catalog.default_unit, 0.0, 0.0, p))
    out.sort(key=lambda r: (not r["configured"], r["name"].lower()))
    return out


def product_view(input_id: int, name: str, unit: str, avail: float, unit_cost: float, p: LivestockProduct | None) -> dict:
    du = dose_unit(unit)
    if p is None:
        how = "Falta dizer a dose e a carência"
    elif p.dose_mode == "peso":
        how = f"{herd.fmt_num(_f(p.dose_ml), 1)} {du} a cada {herd.fmt_num(_f(p.dose_per_kg), 0)} kg"
    else:
        how = f"{herd.fmt_num(_f(p.dose_ml), 1)} {du} por animal"
    if p is not None:
        how += f" · carência {p.withdrawal_days} dia{'s' if p.withdrawal_days != 1 else ''}" if p.withdrawal_days else " · sem carência"
        if p.booster_days:
            how += f" · reforço em {p.booster_days} dias"
    return {
        "input_id": input_id, "id": p.id if p else None, "name": name, "unit": unit, "dose_unit": du,
        "available": round(avail, 2), "available_text": qty_text(avail, unit), "unit_cost": unit_cost,
        "configured": p is not None, "kind": p.kind if p else "vacina", "kind_label": KINDS.get(p.kind if p else "", ""),
        "dose_mode": p.dose_mode if p else "fixa", "dose_ml": _f(p.dose_ml) if p and p.dose_ml is not None else None,
        "dose_per_kg": _f(p.dose_per_kg) if p and p.dose_per_kg is not None else None,
        "withdrawal_days": p.withdrawal_days if p else 0, "booster_days": p.booster_days if p else None, "how": how,
    }


def save_product(db: Session, farm: Farm, payload: dict) -> LivestockProduct:
    input_id = herd._opt_id(payload.get("input_id"))
    cat = db.get(InputCatalog, input_id) if input_id else None
    if cat is None or cat.organization_id not in (None, farm.organization_id):
        raise herd.HerdError("Escolha um produto do estoque.")
    kind = payload.get("kind") if payload.get("kind") in KINDS else "outro"
    mode = "peso" if payload.get("dose_mode") == "peso" else "fixa"
    dose = herd._num(payload.get("dose_ml"), "a dose")
    if not dose or dose <= 0:
        raise herd.HerdError("Informe a dose.")
    per_kg = herd._num(payload.get("dose_per_kg"), "o peso de referência") if mode == "peso" else None
    if mode == "peso" and (not per_kg or per_kg <= 0):
        raise herd.HerdError("Informe a cada quantos kg vai a dose.")
    withdrawal = int(herd._num(payload.get("withdrawal_days"), "a carência") or 0)
    booster = int(herd._num(payload.get("booster_days"), "o reforço") or 0) or None
    if withdrawal < 0 or withdrawal > 400 or (booster is not None and not 1 <= booster <= 400):
        raise herd.HerdError("Confira os dias de carência e de reforço.")
    p = db.query(LivestockProduct).filter(LivestockProduct.organization_id == farm.organization_id, LivestockProduct.input_id == cat.id).one_or_none()
    if p is None:
        p = LivestockProduct(organization_id=farm.organization_id, input_id=cat.id, created_at=herd._now())
        db.add(p)
    else:
        p.version = (p.version or 1) + 1
    p.kind, p.dose_mode, p.dose_ml, p.dose_per_kg = kind, mode, dose, per_kg
    p.withdrawal_days, p.booster_days, p.notes = withdrawal, booster, herd._clean(payload.get("notes"), 200)
    p.updated_at = herd._now()
    db.flush()
    return p


def dose_for(product: dict, kg: float | None) -> float | None:
    if not product.get("configured") or not product.get("dose_ml"):
        return None
    if product["dose_mode"] == "peso":
        if not kg or not product.get("dose_per_kg"):
            return None
        return round(kg / product["dose_per_kg"] * product["dose_ml"], 1)
    return round(product["dose_ml"], 1)


# ---------------------------------------------------------------- carência


def carence_by_animal(db: Session, farm: Farm, today: date) -> dict[int, tuple[date, str]]:
    """Animais em carência hoje: {animal_id: (livre para abate em, produto)}."""
    rows = (
        db.query(LivestockApplication.animal_id, LivestockApplication.withdrawal_until, LivestockApplication.product_name)
        .filter(LivestockApplication.farm_id == farm.id, LivestockApplication.withdrawal_until > today).all()
    )
    out: dict[int, tuple[date, str]] = {}
    for aid, until, name in rows:
        if aid not in out or until > out[aid][0]:
            out[aid] = (until, name)
    return out


def carence_rows(db: Session, farm: Farm, today: date) -> list[dict]:
    """Carências agrupadas por aplicação (mesmo produto, dia e lote)."""
    apps = (
        db.query(LivestockApplication).filter(LivestockApplication.farm_id == farm.id, LivestockApplication.withdrawal_until > today)
        .order_by(LivestockApplication.withdrawal_until.desc()).all()
    )
    active = {a.id for a in herd._active(db, farm)}
    lots = {lot.id: lot.name for lot in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id).all()}
    groups: dict[tuple, list[LivestockApplication]] = defaultdict(list)
    for a in apps:
        if a.animal_id in active:
            groups[(a.product_name, a.applied_date, a.withdrawal_until, a.lot_id if a.session_id else ("a", a.animal_id))].append(a)
    tags = {a.id: herd.tag_label(a) for a in db.query(LivestockAnimal).filter(LivestockAnimal.id.in_({a.animal_id for a in apps} or {0})).all()}
    out = []
    for (name, applied, until, key), items in groups.items():
        if len(items) == 1:
            who, link = tags.get(items[0].animal_id, "Animal"), items[0].animal_id
        else:
            who, link = f"{lots.get(items[0].lot_id, 'Animais')} · {len(items)} animais", None
        out.append({"who": who, "animal_id": link, "product": name, "applied": herd.fmt_day(applied), "until": herd.fmt_day(until),
                    "days": (until - today).days, "sort": until})
    out.sort(key=lambda r: r["sort"], reverse=True)
    for r in out:
        r.pop("sort")
    return out


# ---------------------------------------------------------------- aplicação avulsa (fora do curral)


def _stock_out(db: Session, farm: Farm, product: dict, amount: float, day: date, note: str, reference_type: str, reference_id: int | None):
    """Baixa no estoque (amount em ml/g; convertido para a unidade do estoque)."""
    from app.services.forms import create_manual_stock_output  # import pesado: só quando grava

    qty = round(max(to_stock(amount, product["unit"]), 0.01), 2)
    out = create_manual_stock_output(
        FarmRepository(db),
        {"input_id": product["input_id"], "quantity": qty, "unit": product["unit"], "farm_id": farm.id, "movement_date": day.isoformat(),
         "notes": note[:200], "origin": STOCK_ORIGIN},
        commit=False,
    )
    out.reference_type = reference_type
    out.reference_id = reference_id
    db.add(out)
    return out


def stock_line(product: dict, amount: float) -> tuple[dict, str | None]:
    used = to_stock(amount, product["unit"])
    after = product["available"] - used
    line = {"label": f"{product['name']} no estoque", "value": f"{qty_text(product['available'], product['unit'])} → {qty_text(max(after, 0), product['unit'])}"}
    error = None
    if after < -0.005:
        error = f"Falta {product['name']} no estoque: precisa de {qty_text(used, product['unit'])} e tem {product['available_text']}. Lance a compra em Insumos antes."
    return line, error


def _find_product(db: Session, farm: Farm, input_id, today: date) -> dict:
    iid = herd._opt_id(input_id)
    product = next((p for p in stock_products(db, farm, today) if p["input_id"] == iid), None)
    if product is None:
        raise herd.HerdError("Escolha um produto do estoque.")
    if not product["configured"]:
        raise herd.HerdError(f"Diga antes a dose e a carência de {product['name']}.")
    return product


def apply(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date, *, confirm: bool) -> dict:
    product = _find_product(db, farm, payload.get("input_id"), today)
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise herd.HerdError("A data não pode ser depois de hoje.")
    animals, lot = herd._pick_animals(db, farm, payload)
    if not animals:
        raise herd.HerdError("Este lote não tem animais.")
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    override = herd._num(payload.get("dose"), "a dose")
    doses: dict[int, float] = {}
    missing = []
    for a in animals:
        d = override if override else dose_for(product, kg.get(a.id, (None, None))[1])
        if not d:
            missing.append(herd.tag_label(a))
        else:
            doses[a.id] = d
    if missing:
        raise herd.HerdError(f"Sem peso para calcular a dose de {', '.join(missing[:5])}{'…' if len(missing) > 5 else ''}. Pese antes ou informe a dose.")
    total = sum(doses.values())
    line, error = stock_line(product, total)
    if error:
        raise herd.HerdError(error)
    until = day + timedelta(days=product["withdrawal_days"]) if product["withdrawal_days"] else None
    who = f"o lote {lot.name}" if lot else (herd.tag_label(animals[0]) if len(animals) == 1 else f"{len(animals)} animais")
    lines = [line]
    if len(animals) == 1:
        lines.append({"label": "Dose", "value": qty_text(total, product["dose_unit"])})
    else:
        lines.append({"label": "Dose total", "value": f"{qty_text(total, product['dose_unit'])} em {len(animals)} animais"})
    cost = round(to_stock(total, product["unit"]) * product["unit_cost"], 2)
    if cost:
        lines.append({"label": "Custo (preço médio do estoque)", "value": money(cost)})
    if until and until > today:
        lines.append({"label": f"{who[0].upper()}{who[1:]} livre para abate em", "value": herd.fmt_day(until)})
    if not confirm:
        return {"lines": lines, "warnings": []}
    reason = herd._clean(payload.get("reason"), 160)
    out = _stock_out(db, farm, product, total, day, f"{product['name']} em {who}" + (f" ({reason})" if reason else ""), "livestock_application", None)
    real_cost = float(out.total_cost or 0)
    first = None
    for a in animals:
        row = LivestockApplication(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, product_id=product["id"],
                                   product_name=product["name"], applied_date=day, dose=doses[a.id], dose_unit=product["dose_unit"], reason=reason,
                                   withdrawal_until=until, cost=round(real_cost * doses[a.id] / total, 2) if total else None, lot_id=a.lot_id,
                                   created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now())
        db.add(row)
        first = first or row
    db.flush()
    out.reference_id = first.id if first else None
    if product["booster_days"]:
        _task(db, farm, f"Reforço: {product['name']}", day + timedelta(days=product["booster_days"]), product["id"], lot.id if lot else None, len(animals), None)
    return {"message": f"{product['name']} registrado em {who}."}


def money(value: float) -> str:
    return "R$ " + f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _task(db: Session, farm: Farm, title: str, due: date, product_id, lot_id, heads: int, session_id) -> LivestockHealthTask:
    t = LivestockHealthTask(organization_id=farm.organization_id, farm_id=farm.id, title=title[:160], due_date=due, product_id=product_id,
                            lot_id=lot_id, head_count=heads, session_id=session_id, status="pendente", created_at=herd._now(), updated_at=herd._now())
    db.add(t)
    return t


# ---------------------------------------------------------------- calendário


def _month_date(year: int, month: int, day: int) -> date:
    for d in (day, 28):
        try:
            return date(year, month, d)
        except ValueError:
            continue
    return date(year, month, 1)


def rule_targets(rule: LivestockHealthRule, animals, today: date) -> list:
    values = [v for v in (rule.target_values or "").split(",") if v]
    if rule.target == "lotes":
        ids = {int(v) for v in values if v.isdigit()}
        return [a for a in animals if a.lot_id in ids]
    if rule.target == "categorias":
        return [a for a in animals if herd.category(a, today) in values]
    return list(animals)


def calendar(db: Session, farm: Farm, today: date, horizon_days: int = 365) -> list[dict]:
    animals = herd._active(db, farm)
    end = today + timedelta(days=horizon_days)
    lots = {lot.id: lot.name for lot in herd._lots(db, farm)}
    items = []
    for t in db.query(LivestockHealthTask).filter(LivestockHealthTask.farm_id == farm.id, LivestockHealthTask.status == "pendente",
                                                  LivestockHealthTask.due_date <= end).all():
        where = lots.get(t.lot_id, "Animais avulsos" if t.lot_id is None else "Lote")
        items.append({"id": f"t{t.id}", "task_id": t.id, "date": t.due_date, "title": t.title,
                      "sub": f"{where} · {t.head_count} {'animal' if t.head_count == 1 else 'animais'}" + (" · marcado no manejo" if t.session_id else ""),
                      "tag": "Atrasado" if t.due_date < today else "Marcado", "tone": "err" if t.due_date < today else "info", "lot_id": t.lot_id})
    for r in db.query(LivestockHealthRule).filter(LivestockHealthRule.farm_id == farm.id, LivestockHealthRule.is_active.is_(True)).all():
        targets = rule_targets(r, animals, today)
        who = {"todos": "Todo o rebanho", "lotes": ", ".join(lots.get(int(v), "") for v in (r.target_values or "").split(",") if v.isdigit()),
               "categorias": ", ".join(herd.CATEGORY_PLURAL.get(v, v) for v in (r.target_values or "").split(",") if v)}.get(r.target, "")
        months = sorted({int(m) for m in r.months.split(",") if m.strip().isdigit() and 1 <= int(m) <= 12})
        for year in (today.year, today.year + 1):
            for m in months:
                day = _month_date(year, m, r.day or 1)
                if today <= day <= end:
                    items.append({"id": f"r{r.id}-{day.isoformat()}", "rule_id": r.id, "date": day, "title": r.title,
                                  "sub": f"{who or 'Ninguém no momento'} · {len(targets)} {'animal' if len(targets) == 1 else 'animais'} · regra da fazenda",
                                  "tag": "Regra da fazenda", "tone": "mute"})
    # Brucelose (B19): bezerras de 3 a 8 meses ainda sem a vacina.
    vaccinated = {aid for (aid,) in db.query(LivestockApplication.animal_id).filter(
        LivestockApplication.farm_id == farm.id, LivestockApplication.product_name.ilike("%brucel%")).all()}
    due = []
    for a in animals:
        if a.sex != "F" or not a.birth_date or a.id in vaccinated:
            continue
        months_old = herd.age_months(a.birth_date, today)
        if months_old is not None and months_old <= 8:
            limit = _add_months(a.birth_date, 8)
            due.append((limit, months_old >= 3))
    in_age = [d for d, ok in due if ok]
    if in_age:
        limit = min(in_age)
        items.append({"id": "b19", "date": limit, "title": "Brucelose (B19) nas bezerras",
                      "sub": f"{len(in_age)} bezerra{'s' if len(in_age) != 1 else ''} entre 3 e 8 meses · obrigatória · aplicada pelo veterinário cadastrado, que emite o atestado",
                      "tag": "Obrigatória", "tone": "warn", "b19": True})
    items.sort(key=lambda i: i["date"])
    for i in items:
        i["day"] = f"{i['date'].day:02d}"
        i["month"] = MONTHS[i["date"].month - 1]
        i["iso"] = i["date"].isoformat()
        i.pop("date")
    return items


def _add_months(day: date, months: int) -> date:
    m = day.month - 1 + months
    return _month_date(day.year + m // 12, m % 12 + 1, day.day)


def save_rule(db: Session, farm: Farm, payload: dict, rule_id=None) -> LivestockHealthRule:
    title = herd._clean(payload.get("title"), 160)
    if not title:
        raise herd.HerdError("Dê um nome para a regra (ex.: Vermifugação das águas).")
    months = sorted({int(m) for m in (payload.get("months") or []) if str(m).isdigit() and 1 <= int(m) <= 12})
    if not months:
        raise herd.HerdError("Escolha pelo menos um mês.")
    target = payload.get("target") if payload.get("target") in ("todos", "lotes", "categorias") else "todos"
    values = [str(v) for v in (payload.get("target_values") or []) if str(v)]
    if target != "todos" and not values:
        raise herd.HerdError("Escolha os lotes ou as categorias.")
    day = int(herd._num(payload.get("day"), "o dia") or 1)
    if not 1 <= day <= 28:
        raise herd.HerdError("Use um dia entre 1 e 28.")
    product_id = herd._opt_id(payload.get("product_id"))
    if product_id and db.get(LivestockProduct, product_id) is None:
        product_id = None
    if rule_id:
        r = herd._get(db, LivestockHealthRule, farm, rule_id, "Regra não encontrada.")
        r.version = (r.version or 1) + 1
    else:
        r = LivestockHealthRule(organization_id=farm.organization_id, farm_id=farm.id, created_at=herd._now())
        db.add(r)
    r.title, r.months, r.day, r.target, r.target_values, r.product_id = title, ",".join(map(str, months)), day, target, ",".join(values) if target != "todos" else None, product_id
    r.is_active = True
    r.updated_at = herd._now()
    db.flush()
    return r


def delete_rule(db: Session, farm: Farm, rule_id) -> str:
    r = herd._get(db, LivestockHealthRule, farm, rule_id, "Regra não encontrada.")
    r.is_active = False
    r.version = (r.version or 1) + 1
    r.updated_at = herd._now()
    return f"Regra {r.title} tirada do calendário."


def close_task(db: Session, farm: Farm, task_id, status: str) -> str:
    t = herd._get(db, LivestockHealthTask, farm, task_id, "Tarefa não encontrada.")
    t.status = "feito" if status == "feito" else "cancelado"
    t.version = (t.version or 1) + 1
    t.updated_at = herd._now()
    return f"{t.title}: {'marcado como feito' if t.status == 'feito' else 'tirado do calendário'}."


def rules(db: Session, farm: Farm) -> list[dict]:
    lots = {lot.id: lot.name for lot in herd._lots(db, farm)}
    out = []
    for r in db.query(LivestockHealthRule).filter(LivestockHealthRule.farm_id == farm.id, LivestockHealthRule.is_active.is_(True)).order_by(LivestockHealthRule.title).all():
        months = [int(m) for m in r.months.split(",") if m.isdigit()]
        vals = [v for v in (r.target_values or "").split(",") if v]
        who = "Todo o rebanho" if r.target == "todos" else (", ".join(lots.get(int(v), "?") for v in vals if v.isdigit()) if r.target == "lotes" else ", ".join(herd.CATEGORY_PLURAL.get(v, v) for v in vals))
        out.append({"id": r.id, "title": r.title, "months": months, "months_text": ", ".join(MONTHS[m - 1] for m in months), "day": r.day,
                    "target": r.target, "target_values": vals, "who": who, "product_id": r.product_id})
    return out


# ---------------------------------------------------------------- telas


def history_rows(db: Session, farm: Farm, limit: int = 60, animal_id: int | None = None) -> list[dict]:
    q = db.query(LivestockApplication).filter(LivestockApplication.farm_id == farm.id)
    if animal_id:
        q = q.filter(LivestockApplication.animal_id == animal_id)
    apps = q.order_by(LivestockApplication.applied_date.desc(), LivestockApplication.id.desc()).limit(4000).all()
    lots = {lot.id: lot.name for lot in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id).all()}
    users = herd._users(db, [a.created_by_user_id for a in apps])
    if animal_id:
        return [{"date": herd.fmt_day(a.applied_date), "product": a.product_name, "dose": qty_text(_f(a.dose), a.dose_unit) if a.dose else "—",
                 "reason": a.reason or ("Manejo do lote" if a.session_id else "—"), "until": herd.fmt_day(a.withdrawal_until) if a.withdrawal_until else "—"}
                for a in apps[:limit]]
    groups: dict[tuple, list[LivestockApplication]] = defaultdict(list)
    for a in apps:
        groups[(a.applied_date, a.product_name, a.session_id or ("x", a.reason), a.created_by_user_id)].append(a)
    tags = {}
    singles = [items[0].animal_id for items in groups.values() if len(items) == 1]
    if singles:
        tags = {x.id: herd.tag_label(x) for x in db.query(LivestockAnimal).filter(LivestockAnimal.id.in_(singles)).all()}
    out = []
    for (day, name, _key, uid), items in groups.items():
        total = sum(_f(i.dose) for i in items)
        lot_names = sorted({lots.get(i.lot_id, "Avulsos") for i in items})
        who = tags.get(items[0].animal_id, "Animal") + (f" · {items[0].reason}" if items[0].reason else "") if len(items) == 1 else f"{', '.join(lot_names)} · {len(items)}"
        out.append({"date": herd.fmt_day(day), "product": name, "who": who, "qty": qty_text(total, items[0].dose_unit),
                    "cost": money(sum(_f(i.cost) for i in items)) if any(i.cost for i in items) else "—", "user": users.get(uid, "—"), "sort": day})
    out.sort(key=lambda r: r["sort"], reverse=True)
    for r in out:
        r.pop("sort")
    return out[:limit]


def summary(db: Session, farm: Farm, today: date) -> dict:
    cal = calendar(db, farm, today)
    soon = [c for c in cal if date.fromisoformat(c["iso"]) <= today + timedelta(days=30)]
    month_start = today.replace(day=1)
    month_apps = db.query(LivestockApplication).filter(LivestockApplication.farm_id == farm.id, LivestockApplication.applied_date >= month_start).all()
    sessions = {a.session_id for a in month_apps if a.session_id}
    carence = carence_by_animal(db, farm, today)
    active = {a.id for a in herd._active(db, farm)}
    return {
        "soon": len(soon), "carence": sum(1 for aid in carence if aid in active),
        "month_apps": len(month_apps), "month_sessions": len(sessions),
        "month_cost": money(sum(_f(a.cost) for a in month_apps)),
        "calendar": cal, "carences": carence_rows(db, farm, today), "history": history_rows(db, farm), "rules": rules(db, farm),
    }


def animal_health(db: Session, farm: Farm, animal_id: int, today: date) -> dict:
    carence = carence_by_animal(db, farm, today).get(animal_id)
    return {"rows": history_rows(db, farm, 80, animal_id=animal_id),
            "carence_until": herd.fmt_day(carence[0]) if carence else "", "carence_product": carence[1] if carence else ""}
