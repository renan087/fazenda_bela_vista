"""Pecuária (etapa 2): pesagens, ganho de peso por dia, arrobas e previsão de abate.

- Ganho por dia de um animal = (última pesagem − a anterior) ÷ dias entre elas.
- Ganho do lote = média do ganho dos animais do lote que têm duas pesagens.
- Arroba no pasto: peso vivo ÷ 30 (estimativa, sem rendimento de carcaça).
- Previsão de abate: (meta do lote − peso médio) ÷ ganho do lote.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import LivestockAnimal, LivestockLot, LivestockSession, LivestockWeighing
from app.services import livestock_herd as herd

MONTHS = ("jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez")
MIN_KG, MAX_KG = 15.0, 1500.0


def kg_text(value) -> str:
    return "—" if value is None else f"{herd.fmt_num(value, 0)} kg"


def gmd_text(value) -> str:
    if value is None:
        return "—"
    return f"{'−' if value < 0 else ''}{herd.fmt_num(abs(value), 2)} kg"


def parse_kg(value, label: str = "o peso") -> float | None:
    if value in (None, ""):
        return None
    try:
        kg = float(str(value).replace(".", "").replace(",", ".") if "," in str(value) else value)
    except (TypeError, ValueError):
        raise herd.HerdError(f"Confira {label}: use só números.")
    if not MIN_KG <= kg <= MAX_KG:
        raise herd.HerdError(f"Confira {label}: {herd.fmt_num(kg, 0)} kg não parece certo.")
    return round(kg, 1)


def history(db: Session, farm_id: int, animal_ids=None) -> dict[int, list[tuple[date, float]]]:
    """Pesagens de cada animal, da mais antiga para a mais nova."""
    q = db.query(LivestockWeighing).filter(LivestockWeighing.farm_id == farm_id)
    if animal_ids is not None:
        ids = list(animal_ids)
        if not ids:
            return {}
        q = q.filter(LivestockWeighing.animal_id.in_(ids))
    out: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for w in q.order_by(LivestockWeighing.weigh_date, LivestockWeighing.id).all():
        out[w.animal_id].append((w.weigh_date, float(w.weight_kg)))
    return out


def gmd(points: list[tuple[date, float]]) -> float | None:
    """Ganho por dia entre as duas últimas pesagens (com pelo menos 7 dias entre elas)."""
    if len(points) < 2:
        return None
    last_day, last_kg = points[-1]
    for day, kg in reversed(points[:-1]):
        days = (last_day - day).days
        if days >= 7:
            return (last_kg - kg) / days
    return None


def gain_since(points: list[tuple[date, float]], kg: float, day: date) -> dict:
    """Comparação de um peso novo com a última pesagem anterior (para o tronco)."""
    before = [(d, w) for d, w in points if d < day]
    if not before:
        return {"text": "Primeira pesagem deste animal", "gmd": None, "diff": None, "drop": False}
    d0, w0 = before[-1]
    days = max((day - d0).days, 1)
    diff = kg - w0
    g = diff / days
    sign = "+" if diff >= 0 else "−"
    text = f"{sign}{herd.fmt_num(abs(diff), 0)} kg em {days} dia{'s' if days != 1 else ''}"
    if days >= 7:
        text += f" · {gmd_text(g)} por dia"
    return {"text": text, "gmd": g if days >= 7 else None, "diff": diff, "drop": diff < 0, "last": f"{herd.fmt_num(w0, 0)} kg em {herd.fmt_day(d0, False)}"}


def _avg(values) -> float | None:
    values = [v for v in values if v is not None]
    return sum(values) / len(values) if values else None


def forecast(avg_kg: float | None, g: float | None, target: float | None, today: date) -> dict:
    if not target:
        return {"text": "Sem meta", "date": None}
    if avg_kg is None:
        return {"text": "Sem pesagem", "date": None}
    if avg_kg >= target:
        return {"text": "Já na meta", "date": today}
    if not g or g <= 0:
        return {"text": "Sem ganho", "date": None}
    days = int((target - avg_kg) / g)
    day = today + timedelta(days=days)
    return {"text": f"{MONTHS[day.month - 1]}/{day.year}", "date": day, "days": days, "pct": round(avg_kg / target * 100)}


def lot_rows(db: Session, farm: Farm, today: date, animals=None, hist=None) -> list[dict]:
    animals = herd._active(db, farm) if animals is None else animals
    hist = history(db, farm.id, [a.id for a in animals]) if hist is None else hist
    lots = herd._lots(db, farm)
    by_lot: dict[int | None, list[LivestockAnimal]] = defaultdict(list)
    for a in animals:
        by_lot[a.lot_id].append(a)
    from app.services import livestock_health as health  # evita import circular

    carence = health.carence_by_animal(db, farm, today)
    rows = []
    for lot in lots + [None]:
        members = by_lot.get(lot.id if lot else None, [])
        if lot is None and not members:
            continue
        weighed = [hist[a.id] for a in members if hist.get(a.id)]
        avg = _avg(p[-1][1] for p in weighed)
        g = _avg(gmd(p) for p in weighed)
        last = max((p[-1][0] for p in weighed), default=None)
        target = float(lot.target_weight_kg) if lot and lot.target_weight_kg else None
        fc = forecast(avg, g, target, today)
        in_carence = sum(1 for a in members if a.id in carence)
        rows.append({
            "id": lot.id if lot else None, "name": lot.name if lot else "Animais avulsos",
            "pasture": lot.pasture.name if lot and lot.pasture else "—", "heads": len(members), "weighed": len(weighed),
            "weighed_text": f"{len(weighed)} de {len(members)}", "avg": avg, "avg_text": kg_text(avg),
            "gmd": g, "gmd_text": gmd_text(g), "gmd_tone": "dn" if g is not None and g < 0 else ("up" if g else ""),
            "last": herd.fmt_day(last, False) if last else "—", "last_iso": last.isoformat() if last else "",
            "stale": bool(members) and (last is None or (today - last).days > 90),
            "target": target, "target_text": kg_text(target) if target else "", "forecast": fc["text"], "forecast_pct": fc.get("pct"),
            "forecast_days": fc.get("days"), "carence": in_carence,
        })
    return rows


def chart(db: Session, farm: Farm, today: date, months: int = 6) -> dict:
    """Peso médio por lote em cada mês (pela pesagem do mês)."""
    start = (today.replace(day=1) - timedelta(days=31 * (months - 1))).replace(day=1)
    rows = (
        db.query(LivestockWeighing.lot_id, LivestockWeighing.weigh_date, LivestockWeighing.weight_kg)
        .filter(LivestockWeighing.farm_id == farm.id, LivestockWeighing.weigh_date >= start).all()
    )
    names = {lot.id: lot.name for lot in herd._lots(db, farm)}
    buckets: dict[int, dict[tuple[int, int], list[float]]] = defaultdict(lambda: defaultdict(list))
    for lot_id, day, kg in rows:
        if lot_id in names:
            buckets[lot_id][(day.year, day.month)].append(float(kg))
    keys = []
    cur = start
    while cur <= today:
        keys.append((cur.year, cur.month))
        cur = (cur.replace(day=28) + timedelta(days=5)).replace(day=1)
    series = []
    for lot_id, by_month in buckets.items():
        points = [round(sum(v) / len(v)) if (v := by_month.get(k)) else None for k in keys]
        if sum(1 for p in points if p is not None) >= 1:
            series.append({"name": names[lot_id], "points": points})
    series.sort(key=lambda s: -(next((p for p in reversed(s["points"]) if p is not None), 0)))
    return {"labels": [f"{MONTHS[m - 1]}/{str(y)[2:]}" for y, m in keys], "series": series[:6]}


def sessions(db: Session, farm: Farm, limit: int = 30) -> list[dict]:
    q = (
        db.query(LivestockWeighing.session_id, LivestockWeighing.weigh_date, LivestockWeighing.source, LivestockWeighing.weight_kg,
                 LivestockWeighing.lot_id, LivestockWeighing.created_by_user_id)
        .filter(LivestockWeighing.farm_id == farm.id).order_by(LivestockWeighing.weigh_date.desc()).limit(5000).all()
    )
    groups: dict[tuple, dict] = {}
    for sid, day, source, kg, lot_id, uid in q:
        key = (sid, day, source if sid is None else "")
        g = groups.setdefault(key, {"day": day, "source": source, "kgs": [], "lots": set(), "uid": uid, "sid": sid})
        g["kgs"].append(float(kg))
        g["lots"].add(lot_id)
    names = {lot.id: lot.name for lot in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id).all()}
    session_rows = {s.id: s for s in db.query(LivestockSession).filter(LivestockSession.farm_id == farm.id).all()}
    users = herd._users(db, [g["uid"] for g in groups.values()])
    how = {"curral": "Curral", "avulsa": "Peso avulso", "balanca": "Arquivo da balança"}
    out = []
    for g in sorted(groups.values(), key=lambda g: g["day"], reverse=True)[:limit]:
        s = session_rows.get(g["sid"])
        acts = (s.actions or "").split(",") if s else []
        extra = [x for x in ("vacinar", "vermifugar", "medicar") if x in acts]
        lot_text = ", ".join(sorted(names.get(i, "Avulsos") for i in g["lots"])) or "—"
        out.append({
            "date": herd.fmt_day(g["day"]), "who": lot_text, "count": len(g["kgs"]), "avg": kg_text(_avg(g["kgs"])),
            "how": how.get(g["source"], "Curral") + (" com " + " e ".join({"vacinar": "vacina", "vermifugar": "vermífugo", "medicar": "remédio"}[x] for x in extra) if extra else ""),
            "user": users.get(g["uid"], "—"),
        })
    return out


def animal_rows(db: Session, farm: Farm, today: date, animals=None, hist=None) -> list[dict]:
    animals = herd._active(db, farm) if animals is None else animals
    hist = history(db, farm.id, [a.id for a in animals]) if hist is None else hist
    lots = {lot.id: lot.name for lot in herd._lots(db, farm)}
    rows = []
    for a in animals:
        pts = hist.get(a.id)
        if not pts:
            continue
        g = gmd(pts)
        rows.append({"id": a.id, "tag": herd.tag_label(a), "lot": lots.get(a.lot_id, "Sem lote"), "kg": pts[-1][1], "kg_text": kg_text(pts[-1][1]),
                     "date": herd.fmt_day(pts[-1][0], False), "gmd": g, "gmd_text": gmd_text(g), "gmd_tone": "dn" if g is not None and g < 0 else ""})
    return rows


def summary(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    hist = history(db, farm.id, [a.id for a in animals])
    weighed = [hist[a.id] for a in animals if hist.get(a.id)]
    total_kg = sum(p[-1][1] for p in weighed)
    recent = [gmd(p) for p in weighed if (today - p[-1][0]).days <= 90]
    stale = [a for a in animals if not hist.get(a.id) or (today - hist[a.id][-1][0]).days > 90]
    avg = total_kg / len(weighed) if weighed else None
    g = _avg(recent)
    stale_lots = sorted({a.lot.name if a.lot else "avulsos" for a in stale})
    lots = lot_rows(db, farm, today, animals, hist)
    ready = sorted((r for r in lots if r["forecast_days"] is not None), key=lambda r: r["forecast_days"])
    return {
        "avg_text": kg_text(avg), "weighed_text": f"{len(weighed)} de {len(animals)} com pesagem",
        "gmd_text": gmd_text(g), "arrobas_text": f"{herd.fmt_int(round(total_kg / 30))} @" if weighed else "—",
        "stale": len(stale), "stale_text": ", ".join(stale_lots[:3]) + ("…" if len(stale_lots) > 3 else "") if stale else "todos pesados há pouco",
        "lots": lots, "next_ready": ready[0] if ready else None,
        "chart": chart(db, farm, today), "sessions": sessions(db, farm), "animals": animal_rows(db, farm, today, animals, hist),
        "today": today.isoformat(),
        "lot_choices": [{"id": lot.id, "name": lot.name, "target": float(lot.target_weight_kg) if lot.target_weight_kg else None} for lot in herd._lots(db, farm)],
    }


def set_target(db: Session, farm: Farm, lot_id, value) -> LivestockLot:
    lot = herd._get(db, LivestockLot, farm, lot_id, "Lote não encontrado.")
    lot.target_weight_kg = parse_kg(value, "a meta de abate") if value not in (None, "") else None
    lot.version = (lot.version or 1) + 1
    lot.updated_at = herd._now()
    return lot


def record_single(db: Session, farm: Farm, animal_id, value, day, user_id, today: date, *, confirm: bool) -> dict:
    """Peso avulso de um animal (fora do curral)."""
    a = herd._get(db, LivestockAnimal, farm, animal_id, "Animal não encontrado.")
    if a.status != "ativo":
        raise herd.HerdError("Este animal não está mais no rebanho.")
    day = herd.parse_day(day or today)
    if day > today:
        raise herd.HerdError("A data não pode ser depois de hoje.")
    kg = parse_kg(value)
    if kg is None:
        raise herd.HerdError("Informe o peso.")
    pts = history(db, farm.id, [a.id]).get(a.id, [])
    gain = gain_since(pts, kg, day)
    lines = [{"label": "Peso", "value": f"{gain.get('last', 'sem pesagem').split(' em ')[0]} → {kg_text(kg)}"}, {"label": "Desde a última", "value": gain["text"]}]
    warnings = ["Perdeu peso desde a última pesagem. Vale olhar o animal."] if gain["drop"] else []
    if not confirm:
        return {"lines": lines, "warnings": warnings}
    db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=day, weight_kg=kg,
                             lot_id=a.lot_id, source="avulsa", created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    return {"message": f"Peso de {herd.tag_label(a)} registrado: {kg_text(kg)}."}


def animal_weights(db: Session, farm: Farm, animal_id: int) -> dict:
    pts = history(db, farm.id, [animal_id]).get(animal_id, [])
    rows = []
    for i, (day, kg) in enumerate(pts):
        g = None
        if i:
            d0, k0 = pts[i - 1]
            days = (day - d0).days
            g = (kg - k0) / days if days >= 7 else None
        rows.append({"date": herd.fmt_day(day), "iso": day.isoformat(), "kg": kg, "kg_text": kg_text(kg), "gmd_text": gmd_text(g), "gmd_tone": "dn" if g is not None and g < 0 else ""})
    last = pts[-1] if pts else None
    prev = pts[-2] if len(pts) > 1 else None
    long = None
    if len(pts) > 1:
        first = next(((d, k) for d, k in pts if (pts[-1][0] - d).days <= 190), pts[0])
        days = (pts[-1][0] - first[0]).days
        long = (pts[-1][1] - first[1]) / days if days >= 7 else None
    return {
        "rows": list(reversed(rows)), "points": [{"iso": r["iso"], "kg": r["kg"]} for r in rows],
        "last_text": kg_text(last[1]) if last else "—", "last_date": herd.fmt_day(last[0], False) if last else "",
        "diff_text": (("+" if last[1] >= prev[1] else "−") + herd.fmt_num(abs(last[1] - prev[1]), 0) + " kg desde " + herd.fmt_day(prev[0], False)) if prev else "",
        "diff_drop": bool(prev and last[1] < prev[1]), "gmd_long_text": gmd_text(long),
    }


# ---------------------------------------------------------------- arquivo da balança


def read_scale(db: Session, farm: Farm, filename: str, content: bytes, today: date) -> dict:
    """Lê o arquivo exportado da balança (CSV ou Excel): uma coluna de brinco e uma de peso; data opcional."""
    from app.services import livestock_import as imp

    table = [row for row in imp._read_table(filename, content) if any(str(c or "").strip() for c in row)]
    if len(table) < 2:
        raise herd.HerdError("O arquivo está vazio. Precisa de uma linha de títulos e uma linha por animal.")
    head = [imp._norm(c) for c in table[0]]

    def col(*names):
        return next((i for i, h in enumerate(head) if any(n in h for n in names)), None)

    c_tag, c_kg, c_day = col("brinco", "animal", "identifica", "tag", "eid", "sisbov"), col("peso", "kg"), col("data", "dia")
    if c_tag is None or c_kg is None:
        raise herd.HerdError("Não achei as colunas de brinco e de peso. Deixe na primeira linha os títulos Brinco e Peso.")
    animals = {**{a.sisbov: a for a in herd._active(db, farm) if a.sisbov}, **{a.tag: a for a in herd._active(db, farm) if a.tag}}
    hist = history(db, farm.id, [a.id for a in animals.values()])
    rows, problems, seen = [], [], set()
    for n, raw in enumerate(table[1:], start=2):
        cells = list(raw) + [None] * 3
        tag = str(cells[c_tag] or "").strip()
        if tag.endswith(".0"):
            tag = tag[:-2]
        a = animals.get(tag) or animals.get(tag.lstrip("0")) or next((x for t, x in animals.items() if t.lstrip("0") == tag.lstrip("0") and tag), None)
        if a is None:
            problems.append(f"Linha {n}: brinco {tag or 'vazio'} não está no rebanho.")
            continue
        try:
            kg = parse_kg(cells[c_kg], f"o peso da linha {n}")
            day = herd.parse_day(cells[c_day]) if c_day is not None and cells[c_day] not in (None, "") else today
        except herd.HerdError as exc:
            problems.append(str(exc))
            continue
        if kg is None:
            problems.append(f"Linha {n}: sem peso.")
            continue
        if a.id in seen:
            problems.append(f"Linha {n}: {herd.tag_label(a)} aparece duas vezes; fica a primeira.")
            continue
        if day > today:
            problems.append(f"Linha {n}: data depois de hoje.")
            continue
        seen.add(a.id)
        gain = gain_since(hist.get(a.id, []), kg, day)
        rows.append({"animal_id": a.id, "tag": herd.tag_label(a), "kg": kg, "date": day.isoformat(), "gain": gain["text"], "drop": gain["drop"]})
    if not rows:
        raise herd.HerdError(problems[0] if problems else "Nenhum peso encontrado no arquivo.")
    avg = sum(r["kg"] for r in rows) / len(rows)
    return {"rows": rows, "problems": problems[:30], "count": len(rows), "avg_text": kg_text(avg), "drops": sum(1 for r in rows if r["drop"])}


def save_scale(db: Session, farm: Farm, payload: dict, user_id, today: date) -> dict:
    active = {a.id: a for a in herd._active(db, farm)}
    count = 0
    for r in payload.get("rows") or []:
        a = active.get(herd._opt_id(r.get("animal_id")))
        kg = parse_kg(r.get("kg"))
        day = herd.parse_day(r.get("date") or today)
        if a is None or kg is None or day > today:
            continue
        db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=day, weight_kg=kg,
                                 lot_id=a.lot_id, source="balanca", created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
        count += 1
    if not count:
        raise herd.HerdError("Nenhum peso para gravar.")
    return {"message": f"{count} {'pesagem gravada' if count == 1 else 'pesagens gravadas'} do arquivo da balança."}
