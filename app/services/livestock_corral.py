"""Pecuária (etapa 2): manejo no curral — passa animal por animal (peso e o que foi aplicado) e grava tudo junto.

O navegador (ou o celular) guarda a lista enquanto o gado passa no tronco; o servidor só recebe no fim:
``preview`` devolve o que muda (pesos, estoque, carência, reforço, quem faltou) e ``confirm`` grava o
manejo, as pesagens, as aplicações, a baixa no estoque, o reforço na agenda e as trocas de lote.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import LivestockAnimal, LivestockApplication, LivestockLot, LivestockSession, LivestockWeighing
from app.services import livestock_health as health
from app.services import livestock_herd as herd
from app.services import livestock_weights as weights

ACTIONS = {"pesar": "Pesar", "vacinar": "Vacinar", "vermifugar": "Vermifugar", "medicar": "Medicar", "brucelose": "Brucelose (B19)",
           "contar": "Só contar", "lote": "Trocar de lote"}
MAX_ROWS = 3000


def state(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    lots = herd._lots(db, farm)
    lot_names = {lot.id: lot.name for lot in lots}
    pastures = {p.id: p.name for p in herd._pastures(db, farm)}
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    carence = health.carence_by_animal(db, farm, today)
    heads = Counter(a.lot_id for a in animals)
    rows = []
    for a in animals:
        key = herd.category(a, today)
        w = kg.get(a.id)
        rows.append({
            "id": a.id, "tag": a.tag or "", "tag_text": herd.tag_label(a), "sisbov": a.sisbov or "", "cat": key,
            "cat_label": herd.category_label(a, key), "age": herd.age_label(a, today), "sex": a.sex, "months": herd.age_months(a.birth_date, today),
            "lot_id": a.lot_id, "lot": lot_names.get(a.lot_id, "Sem lote"), "pasture": pastures.get(a.pasture_id, "Sem pasto"),
            "kg": w[1] if w else None, "kg_date": w[0].isoformat() if w else "", "carence": herd.fmt_day(carence[a.id][0]) if a.id in carence else "",
        })
    return {
        "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat(), "animals": rows,
        "lots": [{"id": lot.id, "name": lot.name, "heads": heads.get(lot.id, 0), "pasture": pastures.get(lot.pasture_id, "")} for lot in lots]
                + ([{"id": 0, "name": "Animais avulsos", "heads": heads.get(None, 0), "pasture": ""}] if heads.get(None) else []),
        "products": health.stock_products(db, farm, today), "actions": [{"key": k, "label": v} for k, v in ACTIONS.items()],
        "kinds": [{"key": k, "label": v} for k, v in health.KINDS.items()],
    }


def _ids(values) -> list[int]:
    out = []
    for v in values or []:
        try:
            out.append(int(v))
        except (TypeError, ValueError):
            continue
    return out


def _parse(db: Session, farm: Farm, payload: dict, today: date) -> dict:
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise herd.HerdError("A data não pode ser depois de hoje.")
    raw = payload.get("rows") or []
    if not raw:
        raise herd.HerdError("Nenhum animal passou pelo tronco ainda.")
    if len(raw) > MAX_ROWS:
        raise herd.HerdError(f"Um manejo vai até {MAX_ROWS} animais. Divida em dois.")
    active = {a.id: a for a in herd._active(db, farm)}
    lot_ids = set(_ids(payload.get("lot_ids")))
    lots = {lot.id: lot for lot in herd._lots(db, farm)}
    products = {p["input_id"]: p for p in health.stock_products(db, farm, today)}
    chosen = _ids(payload.get("input_ids"))
    for iid in chosen:
        if iid not in products:
            raise herd.HerdError("Algum produto escolhido não está mais no estoque. Atualize a página.")
        if not products[iid]["configured"]:
            raise herd.HerdError(f"Diga antes a dose e a carência de {products[iid]['name']}.")
    hist = weights.history(db, farm.id, list(active))
    rows, seen = [], set()
    no_dose: list[str] = []
    for r in raw:
        aid = herd._opt_id(r.get("animal_id"))
        a = active.get(aid)
        if a is None:
            raise herd.HerdError("Algum animal da lista não está mais no rebanho. Atualize a página.")
        if aid in seen:
            raise herd.HerdError(f"O {herd.tag_label(a)} passou duas vezes. Tire a linha repetida.")
        seen.add(aid)
        kg = weights.parse_kg(r.get("kg"), f"o peso do {herd.tag_label(a)}")
        last = hist.get(aid, [])
        ref_kg = kg if kg is not None else (last[-1][1] if last else None)
        applied = []
        for iid in _ids(r.get("apply")):
            if iid not in chosen:
                continue
            p = products[iid]
            dose = herd._num((r.get("doses") or {}).get(str(iid)), "a dose") or health.dose_for(p, ref_kg)
            if not dose:
                no_dose.append(herd.tag_label(a))
                continue
            applied.append((p, round(dose, 1)))
        to_lot = herd._opt_id(r.get("to_lot_id"))
        if to_lot and to_lot not in lots:
            raise herd.HerdError("O lote de destino não existe mais. Atualize a página.")
        rows.append({"animal": a, "kg": kg, "last": last, "applied": applied, "note": herd._clean(r.get("note"), 160),
                     "to_lot": lots.get(to_lot) if to_lot and to_lot != a.lot_id else None})
    if no_dose:
        raise herd.HerdError(f"Sem peso para calcular a dose de {', '.join(sorted(set(no_dose))[:5])}. Pese ou informe a dose.")
    return {"day": day, "rows": rows, "lot_ids": lot_ids, "lots": lots, "active": active, "products": products, "chosen": chosen,
            "corral": herd._clean(payload.get("corral"), 80), "actions": [a for a in (payload.get("actions") or []) if a in ACTIONS],
            "booster": payload.get("booster", True) is not False}


def preview(db: Session, farm: Farm, payload: dict, today: date, *, confirm: bool = False, user_id: int | None = None) -> dict:
    p = _parse(db, farm, payload, today)
    day, rows, lots = p["day"], p["rows"], p["lots"]
    lines: list[dict] = []
    warnings: list[str] = []
    lines.append({"label": "Animais que passaram", "value": f"{len(rows)}"})
    weighed = [r for r in rows if r["kg"] is not None]
    if weighed:
        by_lot: dict[int | None, list] = defaultdict(list)
        for r in weighed:
            by_lot[r["animal"].lot_id].append(r)
        lines.append({"label": "Pesagens", "value": f"{len(weighed)} {'animal' if len(weighed) == 1 else 'animais'}"})
        for lot_id, items in by_lot.items():
            name = lots[lot_id].name if lot_id in lots else "Animais avulsos"
            before = [r["last"][-1][1] for r in items if r["last"]]
            after = sum(r["kg"] for r in items) / len(items)
            gains = []
            for r in items:
                prev = [(d, k) for d, k in r["last"] if d < day]
                if prev and (day - prev[-1][0]).days >= 7:
                    gains.append((r["kg"] - prev[-1][1]) / (day - prev[-1][0]).days)
            value = (f"{weights.kg_text(sum(before) / len(before))} → " if before else "") + weights.kg_text(after)
            lines.append({"label": f"Peso médio · {name}", "value": value})
            if gains:
                lines.append({"label": f"Ganho por dia · {name}", "value": weights.gmd_text(sum(gains) / len(gains))})
        drops = [herd.tag_label(r["animal"]) for r in weighed if r["last"] and r["kg"] < r["last"][-1][1]]
        if drops:
            warnings.append(f"Perderam peso: {', '.join(drops[:8])}{'…' if len(drops) > 8 else ''}.")
    # estoque e carência
    used: dict[int, float] = defaultdict(float)
    for r in rows:
        for prod, dose in r["applied"]:
            used[prod["input_id"]] += dose
    errors = []
    cost = 0.0
    for iid, total in used.items():
        prod = p["products"][iid]
        line, error = health.stock_line(prod, total)
        lines.append(line)
        if error:
            errors.append(error)
        cost += health.to_stock(total, prod["unit"]) * prod["unit_cost"]
    if cost:
        lines.append({"label": "Custo do manejo (preço médio do estoque)", "value": health.money(round(cost, 2))})
    carence: dict[str, list] = {}
    for r in rows:
        untils = [day + timedelta(days=prod["withdrawal_days"]) for prod, _dose in r["applied"] if prod["withdrawal_days"]]
        if untils:
            name = lots[r["animal"].lot_id].name if r["animal"].lot_id in lots else "sem lote"
            slot = carence.setdefault(name, [0, max(untils)])
            slot[0] += 1
            slot[1] = max(slot[1], max(untils))
    for name, (count, until) in sorted(carence.items()):
        if until > today:
            who = f"{count} {'animal' if count == 1 else 'animais'} " + ("sem lote" if name == "sem lote" else f"do {name}")
            verb = "fica" if count == 1 else "ficam"
            warnings.append(f"{who} {verb} em carência até {herd.fmt_day(until)}. Até lá o SiSFarm avisa se alguém tentar mandar para o abate.")
    boosters = []
    if p["booster"]:
        for iid in used:
            prod = p["products"][iid]
            if prod["booster_days"]:
                boosters.append((prod, day + timedelta(days=prod["booster_days"])))
                lines.append({"label": f"Reforço de {prod['name']}", "value": f"marcado para {herd.fmt_day(day + timedelta(days=prod['booster_days']))}"})
    # quem saiu de lote / não é do lote escolhido / faltou
    moves = [r for r in rows if r["to_lot"]]
    for r in moves:
        lines.append({"label": herd.tag_label(r["animal"]), "value": f"vai para o lote {r['to_lot'].name}"})
    if p["lot_ids"]:
        strangers = [r for r in rows if (r["animal"].lot_id or 0) not in p["lot_ids"]]
        if strangers:
            warnings.append(f"Passaram animais de outro lote: {', '.join(herd.tag_label(r['animal']) for r in strangers[:6])}{'…' if len(strangers) > 6 else ''}. Eles continuam no lote deles.")
    passed = {r["animal"].id for r in rows}
    kg_all = herd.last_weights(db, farm.id, [a.id for a in p["active"].values()])
    missing = [a for a in p["active"].values() if (a.lot_id or 0) in p["lot_ids"] and a.id not in passed] if p["lot_ids"] else []
    missing_rows = [{"id": a.id, "tag": herd.tag_label(a), "cat": herd.category_label(a, herd.category(a, today)),
                     "kg": weights.kg_text(kg_all[a.id][1]) if a.id in kg_all else "sem pesagem"} for a in sorted(missing, key=lambda a: a.tag or "")]
    if errors:
        if confirm:
            raise herd.HerdError(errors[0])
        warnings = errors + warnings
    if not confirm:
        return {"lines": lines, "warnings": warnings, "missing": missing_rows, "ok": not errors,
                "apart": [{"tag": herd.tag_label(r["animal"]), "lot": r["to_lot"].name, "note": r["note"] or ""} for r in moves]}
    return _save(db, farm, p, user_id, today, used, boosters, cost)


def _save(db: Session, farm: Farm, p: dict, user_id, today: date, used: dict, boosters, cost: float) -> dict:
    day, rows, lots = p["day"], p["rows"], p["lots"]
    lot_names = sorted({lots[r["animal"].lot_id].name if r["animal"].lot_id in lots else "Avulsos" for r in rows})
    s = LivestockSession(organization_id=farm.organization_id, farm_id=farm.id, session_date=day, corral=p["corral"],
                         lot_names=", ".join(lot_names)[:300], actions=",".join(p["actions"])[:120], head_count=len(rows),
                         created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now())
    db.add(s)
    db.flush()
    for r in rows:
        a = r["animal"]
        if r["kg"] is not None:
            db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, session_id=s.id, weigh_date=day,
                                     weight_kg=r["kg"], lot_id=a.lot_id, source="curral", created_by_user_id=user_id,
                                     created_at=herd._now(), updated_at=herd._now()))
    stock_cost: dict[int, float] = {}
    for iid, total in used.items():
        prod = p["products"][iid]
        out = health._stock_out(db, farm, prod, total, day, f"Manejo no curral · {', '.join(lot_names)}", "livestock_session", s.id)
        stock_cost[iid] = float(out.total_cost or 0)
    heads_by_lot: dict[tuple[int, int | None], int] = Counter()
    for r in rows:
        a = r["animal"]
        for prod, dose in r["applied"]:
            iid = prod["input_id"]
            until = day + timedelta(days=prod["withdrawal_days"]) if prod["withdrawal_days"] else None
            share = stock_cost.get(iid, 0) * dose / used[iid] if used[iid] else 0
            db.add(LivestockApplication(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, session_id=s.id, product_id=prod["id"],
                                        product_name=prod["name"], applied_date=day, dose=dose, dose_unit=prod["dose_unit"], reason=r["note"],
                                        withdrawal_until=until, cost=round(share, 2), lot_id=a.lot_id, created_by_user_id=user_id,
                                        created_at=herd._now(), updated_at=herd._now()))
            heads_by_lot[(iid, a.lot_id)] += 1
    for prod, due in boosters:
        for (iid, lot_id), heads in heads_by_lot.items():
            if iid == prod["input_id"]:
                health._task(db, farm, f"Reforço: {prod['name']}", due, prod["id"], lot_id, heads, s.id)
    s.total_cost = round(sum(stock_cost.values()), 2)
    by_dest: dict[int, list[LivestockAnimal]] = defaultdict(list)
    for r in rows:
        if r["to_lot"]:
            by_dest[r["to_lot"].id].append(r["animal"])
    for lot_id, animals in by_dest.items():
        herd.movement(db, farm, {"kind": "troca_lote", "animal_ids": [a.id for a in animals], "to_lot_id": lot_id, "date": day.isoformat()},
                      user_id, today, confirm=True)
    db.flush()
    weighed = sum(1 for r in rows if r["kg"] is not None)
    applied = sum(len(r["applied"]) for r in rows)
    bits = [f"{weighed} pesage{'ns' if weighed != 1 else 'm'}"] if weighed else []
    if applied:
        bits.append(f"{applied} aplicaç{'ões' if applied != 1 else 'ão'}")
    if by_dest:
        bits.append(f"{sum(len(v) for v in by_dest.values())} troca{'s' if sum(len(v) for v in by_dest.values()) != 1 else ''} de lote")
    return {"message": f"Manejo gravado: {len(rows)} {'animal' if len(rows) == 1 else 'animais'}" + (f" · {', '.join(bits)}" if bits else "") + ".",
            "session_id": s.id}


def recent(db: Session, farm: Farm, limit: int = 8) -> list[dict]:
    users = {}
    rows = db.query(LivestockSession).filter(LivestockSession.farm_id == farm.id).order_by(LivestockSession.session_date.desc(), LivestockSession.id.desc()).limit(limit).all()
    users = herd._users(db, [s.created_by_user_id for s in rows])
    return [{"id": s.id, "date": herd.fmt_day(s.session_date), "lots": s.lot_names or "—", "heads": s.head_count,
             "actions": ", ".join(ACTIONS.get(a, a) for a in (s.actions or "").split(",") if a) or "—",
             "cost": health.money(float(s.total_cost)) if s.total_cost else "—", "user": users.get(s.created_by_user_id, "—")} for s in rows]
