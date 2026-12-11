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
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockHealthRule, LivestockHealthTask, LivestockLot, LivestockProduct,
                                  LivestockSession, LivestockWeighing)
from app.services import livestock_breeding as breeding
from app.services import livestock_health as health
from app.services import livestock_herd as herd
from app.services import livestock_trace as trace
from app.services import livestock_weights as weights

ACTIONS = {"pesar": "Pesar", "vacinar": "Vacinar", "vermifugar": "Vermifugar", "medicar": "Medicar", "brucelose": "Brucelose (B19)",
           "contar": "Só contar", "lote": "Trocar de lote", "protocolo": "Passo da IATF", "inseminar": "Inseminar",
           "diagnostico": "Diagnóstico de prenhez", "desmama": "Desmamar", "brincar": "Pôr número oficial"}
MAX_ROWS = 3000


def state(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    lots = herd._lots(db, farm)
    lot_names = {lot.id: lot.name for lot in lots}
    pastures = {p.id: p.name for p in herd._pastures(db, farm)}
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    carence = health.carence_by_animal(db, farm, today)
    heads = Counter(a.lot_id for a in animals)
    repro = breeding.status_map(db, farm, today)
    rows = []
    for a in animals:
        key = herd.category(a, today)
        w = kg.get(a.id)
        rows.append({
            "id": a.id, "tag": a.tag or "", "tag_text": herd.tag_label(a), "sisbov": a.sisbov or "", "cat": key,
            "cat_label": herd.category_label(a, key), "age": herd.age_label(a, today), "sex": a.sex, "months": herd.age_months(a.birth_date, today),
            "lot_id": a.lot_id, "lot": lot_names.get(a.lot_id, "Sem lote"), "pasture": pastures.get(a.pasture_id, "Sem pasto"),
            "kg": w[1] if w else None, "kg_date": w[0].isoformat() if w else "", "carence": herd.fmt_day(carence[a.id][0]) if a.id in carence else "",
            "repro": repro.get(a.id, {}).get("text", ""), "repro_key": repro.get(a.id, {}).get("key", ""), "ia_date": repro.get(a.id, {}).get("ia", ""),
            "ia_sire": repro.get(a.id, {}).get("sire", ""),
        })
    return {
        "farm": {"id": farm.id, "name": farm.name}, "today": today.isoformat(), "animals": rows,
        "lots": [{"id": lot.id, "name": lot.name, "heads": heads.get(lot.id, 0), "pasture": pastures.get(lot.pasture_id, "")} for lot in lots]
                + ([{"id": 0, "name": "Animais avulsos", "heads": heads.get(None, 0), "pasture": ""}] if heads.get(None) else []),
        "products": health.stock_products(db, farm, today), "actions": [{"key": k, "label": v} for k, v in ACTIONS.items()],
        "kinds": [{"key": k, "label": v} for k, v in health.KINDS.items()],
        "sires": _sires(db, farm, today, animals), "breeding_protocols": _protocol_choices(db, farm, today),
        "devices": [{"id": d["id"], "kind": d["kind"], "name": d["name"], "link": d["link"], "stable_secs": d["stable_secs"], "after_read": d["after_read"]}
                    for d in trace.devices(db, farm, today)["devices"]],
    }


def _sires(db: Session, farm: Farm, today: date, animals) -> list[dict]:
    """Opções de sêmen (estoque) e de touro para o tronco."""
    out = [{"name": p["name"], "input_id": p["input_id"], "text": f"{p['available_text']}"} for p in health.stock_products(db, farm, today)
           if breeding.is_semen(p["name"]) and p["available"] > 0]
    out += [{"name": f"Touro {herd.tag_label(a)}", "input_id": None, "text": "monta"} for a in animals if a.sex == "M" and herd.category(a, today) == "touro"]
    return out


def _protocol_choices(db: Session, farm: Farm, today: date) -> list[dict]:
    from app.models.livestock import LivestockProtocol
    rows = db.query(LivestockProtocol).filter(LivestockProtocol.farm_id == farm.id, LivestockProtocol.status == "ativo").all()
    members = breeding._members(db, [p.id for p in rows])
    return [{"id": p.id, "name": p.name, "sire": p.sire or "", "semen_input_id": p.semen_input_id, "animal_ids": members.get(p.id, []),
             "steps": [{"i": s["i"], "label": s["label"], "action": s["action"], "done": s["done"]} for s in breeding._steps(p)]} for p in rows]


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
        rep = r.get("repro") if isinstance(r.get("repro"), dict) else {}
        rows.append({"animal": a, "kg": kg, "last": last, "applied": applied, "note": herd._clean(r.get("note"), 160),
                     "to_lot": lots.get(to_lot) if to_lot and to_lot != a.lot_id else None,
                     "eid": trace.digits(r.get("eid")) or None,
                     "repro": {k: rep.get(k) for k in ("ia", "sire", "semen_input_id", "ecc", "dg", "source", "gest_days")}})
    if no_dose:
        raise herd.HerdError(f"Sem peso para calcular a dose de {', '.join(sorted(set(no_dose))[:5])}. Pese ou informe a dose.")
    actions = [a for a in (payload.get("actions") or []) if a in ACTIONS]
    breeding.parse_rows(rows, actions, active, day)
    for r in rows:
        sid = herd._opt_id(r["repro"].get("semen_input_id"))
        if sid and r["repro"].get("ia") and sid not in products:
            raise herd.HerdError("O sêmen escolhido não está mais no estoque. Atualize a página.")
    return {"day": day, "rows": rows, "lot_ids": lot_ids, "lots": lots, "active": active, "products": products, "chosen": chosen,
            "corral": herd._clean(payload.get("corral"), 80), "actions": actions,
            "booster": payload.get("booster", True) is not False, "protocol_id": payload.get("protocol_id"), "step": payload.get("step")}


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
    id_lines, id_warns, id_errors = trace.corral_rows(db, farm, p, today) if "brincar" in p["actions"] else ([], [], [])
    lines += id_lines
    warnings += id_warns
    rep_lines, rep_warns, semen_use = breeding.corral_preview(db, farm, p, today)
    lines += rep_lines
    warnings += rep_warns
    # estoque e carência
    used: dict[int, float] = defaultdict(float)
    for r in rows:
        for prod, dose in r["applied"]:
            used[prod["input_id"]] += dose
    for iid, n in semen_use.items():
        used[iid] += n
    errors = list(id_errors)
    cost = 0.0
    for iid, total in used.items():
        prod = p["products"][iid]
        line, error = health.stock_line(prod, total)
        lines.append(line)
        if error:
            errors.append(error)
        cost += health.to_stock(total, prod["unit"]) * prod["unit_cost"]
    p["semen_use"] = semen_use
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
    breeding.corral_save(db, farm, p, s, user_id, today)
    if "brincar" in p["actions"]:
        trace.corral_save(db, farm, p, s.id, user_id, today)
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


# ---------------------------------------------------------------- painel do curral
WEIGH_EVERY = 90  # dias entre pesagens: mesma régua de "pesagem antiga" das Pesagens
QUEUE_DAYS = 60  # o que vence nos próximos 60 dias entra em "Para passar"
KIND_ACTION = {"vacina": "vacinar", "vermifugo": "vermifugar", "remedio": "medicar"}
MONTH_FULL = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]
MONTHS = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _when(due: date, today: date) -> dict:
    d = (due - today).days
    if d < 0:
        return {"when": "Atrasado", "when_sub": f"há {_plural(-d, 'dia', 'dias')}", "tone": "late"}
    if d == 0:
        return {"when": "Hoje", "when_sub": herd.fmt_day(due, False), "tone": "soon"}
    if d <= 7:
        return {"when": "Esta semana", "when_sub": f"até {herd.fmt_day(due, False)}", "tone": "soon"}
    return {"when": herd.fmt_day(due, False), "when_sub": f"em {_plural(d, 'dia', 'dias')}", "tone": ""}


def _queue(db: Session, farm: Farm, today: date, animals, lots, lot_info: dict) -> list[dict]:
    by_lot: dict[int, list] = defaultdict(list)
    for a in animals:
        if a.lot_id:
            by_lot[a.lot_id].append(a)
    end = today + timedelta(days=QUEUE_DAYS)
    reasons: dict[int, list[dict]] = defaultdict(list)

    def add(lot_id, due, label, desc, icon, tone, action=None, input_id=None):
        if lot_id in lot_info and due <= end:
            reasons[lot_id].append({"label": label, "desc": desc, "icon": icon, "tone": tone, "action": action, "input_id": input_id,
                                    "due": due, "due_text": ("atrasado " if due < today else "") + herd.fmt_day(due, False)})

    for lot in lots:
        info = lot_info.get(lot.id)
        if not info or not by_lot.get(lot.id):
            continue
        last = date.fromisoformat(info["last_iso"]) if info["last_iso"] else None
        if last is None:
            add(lot.id, today, "Ainda sem pesagem", "nenhum animal do lote foi pesado", "scale", "err", "pesar")
        else:
            due = last + timedelta(days=WEIGH_EVERY)
            ago = (today - last).days
            add(lot.id, due, f"Pesagem há {ago} dias" if due <= today else "Pesar", f"a régua é pesar a cada {WEIGH_EVERY} dias", "scale",
                "err" if due < today else "green", "pesar")
    products = {p.id: p for p in db.query(LivestockProduct).filter(LivestockProduct.organization_id == farm.organization_id).all()}
    for t in db.query(LivestockHealthTask).filter(LivestockHealthTask.farm_id == farm.id, LivestockHealthTask.status == "pendente",
                                                  LivestockHealthTask.due_date <= end).all():
        p = products.get(t.product_id)
        add(t.lot_id, t.due_date, t.title, "marcado no manejo" if t.session_id else "agenda de sanidade", "syringe", "info",
            KIND_ACTION.get(p.kind, "medicar") if p else None, p.input_id if p else None)
    for r in db.query(LivestockHealthRule).filter(LivestockHealthRule.farm_id == farm.id, LivestockHealthRule.is_active.is_(True)).all():
        months = sorted({int(m) for m in r.months.split(",") if m.strip().isdigit() and 1 <= int(m) <= 12})
        days = [health._month_date(y, m, r.day or 1) for y in (today.year, today.year + 1) for m in months]
        nxt = min((d for d in days if today <= d <= end), default=None)
        if nxt is None:
            continue
        p = products.get(r.product_id)
        for lot_id in {a.lot_id for a in health.rule_targets(r, animals, today) if a.lot_id}:
            add(lot_id, nxt, r.title, "calendário sanitário da fazenda", "shield", "ok", KIND_ACTION.get(p.kind, "medicar") if p else None,
                p.input_id if p else None)
    vaccinated = {aid for (aid,) in db.query(LivestockApplication.animal_id).filter(
        LivestockApplication.farm_id == farm.id, LivestockApplication.product_name.ilike("%brucel%")).all()}
    b19: dict[int, list[date]] = defaultdict(list)
    for a in animals:
        months_old = herd.age_months(a.birth_date, today) if a.birth_date else None
        if a.sex == "F" and a.lot_id and a.id not in vaccinated and months_old is not None and 3 <= months_old <= 8:
            b19[a.lot_id].append(health._add_months(a.birth_date, 8))
    for lot_id, limits in b19.items():
        add(lot_id, min(limits), f"{_plural(len(limits), 'bezerra', 'bezerras')} na idade da B19", "obrigatória · com o veterinário cadastrado",
            "shield", "pink", "brucelose")
    out = []
    for lot_id, rs in reasons.items():
        info = lot_info[lot_id]
        rs.sort(key=lambda r: r["due"])
        first = rs[0]["due"]
        acts = list(dict.fromkeys(r["action"] for r in rs if r["action"]))
        inputs = list(dict.fromkeys(r["input_id"] for r in rs if r["input_id"]))
        out.append({**info, **_when(first, today), "due": first.isoformat(), "days": (first - today).days, "acts": acts, "inputs": inputs,
                    "why": [{k: v for k, v in r.items() if k != "due"} for r in rs]})
    out.sort(key=lambda r: r["due"])
    return out


def _session_detail(s: LivestockSession, weighs: list, apps: list, hist: dict) -> dict:
    kgs = [float(w.weight_kg) for w in weighs]
    gains = []
    lost = 0
    for w in weighs:
        prev = [p for p in hist.get(w.animal_id, []) if p[0] < w.weigh_date]
        if prev and (w.weigh_date - prev[-1][0]).days >= 7:
            g = (float(w.weight_kg) - prev[-1][1]) / (w.weigh_date - prev[-1][0]).days
            gains.append(g)
            lost += g < 0
    bins = []
    if len(kgs) >= 4:
        lo, hi = min(kgs), max(kgs)
        step = max(1.0, (hi - lo) / 4)
        edges = [lo + step * i for i in range(5)]
        counts = [0, 0, 0, 0]
        for k in kgs:
            counts[min(3, int((k - lo) / step))] += 1
        top = max(counts) or 1
        bins = [{"label": f"{round(edges[i])}–{round(edges[i + 1])} kg", "n": c, "pct": round(c / top * 100)} for i, c in enumerate(counts)]
    by_prod: dict[str, dict] = {}
    for ap in apps:
        b = by_prod.setdefault(ap.product_name, {"n": 0, "dose": 0.0, "unit": ap.dose_unit, "until": None})
        b["n"] += 1
        b["dose"] += float(ap.dose or 0)
        if ap.withdrawal_until and (b["until"] is None or ap.withdrawal_until > b["until"]):
            b["until"] = ap.withdrawal_until
    rows = []
    if weighs:
        rows.append({"icon": "scale", "tone": "green", "label": "Pesagem", "desc": _plural(len(weighs), "animal pesado", "animais pesados"), "value": str(len(weighs))})
    for name, b in by_prod.items():
        rows.append({"icon": "syringe", "tone": "info", "label": name,
                     "desc": _plural(b["n"], "dose", "doses") + (f" · carência até {herd.fmt_day(b['until'])}" if b["until"] else ""),
                     "value": f"{herd.fmt_num(b['dose'])} {b['unit']}"})
    if lost:
        rows.append({"icon": "alert", "tone": "warn", "label": "Atenção", "desc": f"{_plural(lost, 'animal perdeu', 'animais perderam')} peso", "value": str(lost), "alert": True})
    avg = sum(kgs) / len(kgs) if kgs else None
    g = sum(gains) / len(gains) if gains else None
    return {"avg": weights.kg_text(avg) if avg else "—", "gmd": weights.gmd_text(g) if g is not None else "—", "gmd_tone": "dn" if g is not None and g < 0 else "up",
            "bins": bins, "rows": rows}


def overview(db: Session, farm: Farm, today: date) -> dict:
    """Painel do curral: o que precisa passar no tronco (e por quê), os manejos feitos e os números do mês."""
    animals = herd._active(db, farm)
    lots = herd._lots(db, farm)
    hist = weights.history(db, farm.id, [a.id for a in animals])
    rows = weights.lot_rows(db, farm, today, animals, hist)
    chart = weights.chart(db, farm, today)
    series = {s["name"]: s["points"] for s in chart["series"]}
    lot_info = {}
    for r in rows:
        if not r["id"] or not r["heads"]:
            continue
        lot = next(l for l in lots if l.id == r["id"])
        last = date.fromisoformat(r["last_iso"]) if r["last_iso"] else None
        prev = r["avg"] + r["gmd"] * (today - last).days if r["avg"] and r["gmd"] is not None and last else None
        pts = [(chart["labels"][i], p) for i, p in enumerate(series.get(lot.name, [])) if p is not None][-5:]
        lo, hi = min((p for _, p in pts), default=0), max((p for _, p in pts), default=0)
        lot_info[lot.id] = {"id": lot.id, "name": lot.name, "initials": herd._initials(lot.name), "heads": r["heads"], "pasture": r["pasture"],
                            "sub": f"{r['pasture'] if r['pasture'] != '—' else 'Sem pasto'} · {_plural(r['heads'], 'cabeça', 'cabeças')}",
                            "last_iso": r["last_iso"], "last": r["last"], "avg": r["avg_text"], "gmd": r["gmd_text"], "gmd_tone": r["gmd_tone"],
                            "prev": f"~{weights.kg_text(prev)}" if prev else "—", "carence": r["carence"],
                            "bars": [{"label": lbl.split("/")[0], "kg": p, "pct": round(30 + 70 * (p - lo) / (hi - lo)) if hi > lo else 70} for lbl, p in pts]}
    queue = _queue(db, farm, today, animals, lots, lot_info)
    sessions = db.query(LivestockSession).filter(LivestockSession.farm_id == farm.id).order_by(
        LivestockSession.session_date.desc(), LivestockSession.id.desc()).limit(40).all()
    ids = [s.id for s in sessions]
    weighs = defaultdict(list)
    apps = defaultdict(list)
    if ids:
        for w in db.query(LivestockWeighing).filter(LivestockWeighing.session_id.in_(ids)).all():
            weighs[w.session_id].append(w)
        for ap in db.query(LivestockApplication).filter(LivestockApplication.session_id.in_(ids)).all():
            apps[ap.session_id].append(ap)
    users = herd._users(db, [s.created_by_user_id for s in sessions])
    done = []
    for s in sessions:
        det = _session_detail(s, weighs[s.id], apps[s.id], hist)
        cost = health.money(float(s.total_cost)) if s.total_cost else "R$ 0,00"
        acts = [a for a in (s.actions or "").split(",") if a]
        done.append({"id": s.id, "iso": s.session_date.isoformat(), "day": f"{s.session_date.day:02d}", "mon": MONTHS[s.session_date.month - 1],
                     "month": f"{MONTH_FULL[s.session_date.month - 1]} de {s.session_date.year}",
                     "date": herd.fmt_day(s.session_date), "title": s.lot_names or "Animais avulsos", "corral": s.corral or "",
                     "user": users.get(s.created_by_user_id, "—"), "cost": cost, "heads": s.head_count,
                     "heads_text": _plural(s.head_count, "animal", "animais"), "acts": acts,
                     "kg": f"média {det['avg']}" if weighs[s.id] else ("só contagem" if acts == ["contar"] else "sem pesagem"), **det})
    month_start = today.replace(day=1)
    in_month = [s for s in sessions if s.session_date >= month_start]
    cost_month = sum(float(c or 0) for (c,) in db.query(LivestockApplication.cost).filter(
        LivestockApplication.farm_id == farm.id, LivestockApplication.applied_date >= month_start).all())
    treated = db.query(LivestockApplication.animal_id).filter(LivestockApplication.farm_id == farm.id,
                                                             LivestockApplication.applied_date >= month_start).distinct().count()
    recent_g = [weights.gmd(p) for p in hist.values() if p and (today - p[-1][0]).days <= WEIGH_EVERY]
    g = weights._avg(recent_g)
    soon = [q for q in queue if q["days"] <= 30]
    return {
        "summary": {
            "sessions": len(in_month), "sessions_sub": f"{_plural(sum(s.head_count for s in in_month), 'animal passou', 'animais passaram')}",
            "month": MONTH_FULL[today.month - 1].lower(),
            "gmd": weights.gmd_text(g) if g is not None else "—", "gmd_tone": "dn" if g is not None and g < 0 else "up",
            "queue": len(soon), "queue_sub": (f"{sum(1 for q in soon if q['tone'] == 'late')} atrasado · " if any(q["tone"] == "late" for q in soon) else "")
                                             + _plural(sum(q["heads"] for q in soon), "animal", "animais"),
            "cost": health.money(cost_month), "cost_sub": f"{health.money(cost_month / treated)} por animal tratado" if treated else "nenhuma aplicação no mês",
        },
        "queue": queue, "done": done, "lots_info": list(lot_info.values()),
    }
