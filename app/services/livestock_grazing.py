"""SiSFarm Pecuária — etapa 4: pastagem e nutrição.

Rodízio: cada capim tem um tempo de ocupação e de descanso (ajustável por pasto). Os dias são contados pelas trocas de
pasto registradas (LivestockMovement "troca_pasto") e pelo lote no pasto (LivestockLot.pasture_since). Pasto vedado para a
seca fica fora até a data marcada. Altura do capim é opcional (LivestockPastureCheck).

Cocho: cada lote tem um plano (g por cabeça/dia ou g por kg de peso). Abastecer dá baixa no estoque (origem "pecuaria",
reference_type "livestock_feed") e o custo entra direto em Custos do gado › Nutrição do lote.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import (LivestockAnimal, LivestockFeeding, LivestockFeedPlan, LivestockLot, LivestockMovement, LivestockPasture,
                                  LivestockPastureCheck)
from app.repositories.farm import FarmRepository
from app.services import livestock_health as health
from app.services import livestock_herd as herd
from app.services import livestock_weights as weights
from app.services.livestock_herd import HerdError

FEED_REF = "livestock_feed"
WINDOW_BACK, WINDOW_DAYS = 24, 56
# capim: (palavras, nome, dias de ocupação, dias de descanso, altura de entrada, altura de saída) — referências da Embrapa
GRASSES = [
    (("mombaça", "mombaca"), "Mombaça", 7, 30, 90, 45),
    (("tanzânia", "tanzania"), "Tanzânia", 7, 30, 70, 35),
    (("massai", "zuri", "quênia", "quenia", "aruana"), "Panicum", 7, 28, 60, 30),
    (("tifton", "coast", "estrela", "jiggs"), "Tifton", 7, 25, 25, 10),
    (("xaraés", "xaraes"), "Xaraés", 30, 30, 30, 15),
    (("piatã", "piata", "paiaguás", "paiaguas", "ipyporã", "ipypora"), "Piatã", 30, 30, 35, 20),
    (("humid", "decumbens", "ruziziensis"), "Braquiária", 30, 30, 25, 10),
    (("marandu", "brizantha", "braqui", "brachiaria", "urochloa"), "Marandu", 30, 30, 30, 15),
]
DEFAULT_GRASS = ("Capim", 30, 30, None, None)
LEFTOVERS = {"vazio": "Vazio", "pouco": "Sobrou pouco", "muito": "Sobrou muito", "molhado": "Molhado ou sujo"}
KG = {"kg": 1.0, "kgs": 1.0, "quilo": 1.0, "g": 0.001, "gr": 0.001, "t": 1000.0, "ton": 1000.0, "tonelada": 1000.0}


def season(today: date) -> str:
    return "aguas" if today.month in (10, 11, 12, 1, 2, 3) else "seca"


def grass_info(p: LivestockPasture, today: date) -> dict:
    text = (p.grass or "").lower()
    name, occ, rest, hin, hout = DEFAULT_GRASS
    for keys, n, o, r, a, b in GRASSES:
        if any(k in text for k in keys):
            name, occ, rest, hin, hout = n, o, r, a, b
            break
    if season(today) == "seca":
        rest = round(rest * 1.5)
    return {"name": p.grass or name, "occ": int(p.occupation_days or occ), "rest": int(p.rest_days or rest), "custom": bool(p.occupation_days or p.rest_days),
            "hin": hin, "hout": hout, "continuous": bool(p.continuous)}


def _d(day: date | None, year: bool = False) -> str:
    return herd.fmt_day(day, year) if day else "—"


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


# ---------------------------------------------------------------- ocupação e histórico
def _context(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    pastures = herd._pastures(db, farm)
    lots = herd._lots(db, farm)
    lot_heads = defaultdict(list)
    for a in animals:
        lot_heads[a.lot_id].append(a)
    in_pasture = defaultdict(lambda: {"heads": 0, "ua": 0.0, "lots": []})
    for a in animals:
        slot = in_pasture[a.pasture_id]
        slot["heads"] += 1
        slot["ua"] += herd.ua_of(a, today, kg)
    for l in lots:
        if l.pasture_id and lot_heads.get(l.id):
            in_pasture[l.pasture_id]["lots"].append(l)
    moves = (db.query(LivestockMovement).filter(LivestockMovement.farm_id == farm.id, LivestockMovement.kind == "troca_pasto")
             .order_by(LivestockMovement.move_date, LivestockMovement.id).all())
    checks = defaultdict(list)
    for c in db.query(LivestockPastureCheck).filter(LivestockPastureCheck.farm_id == farm.id).order_by(LivestockPastureCheck.check_date,
                                                                                                         LivestockPastureCheck.id):
        checks[c.pasture_id].append(c)
    gmd = {r["id"]: r["gmd"] for r in weights.lot_rows(db, farm, today) if r.get("id")}
    return {"animals": animals, "kg": kg, "pastures": pastures, "lots": lots, "lot_heads": lot_heads, "load": in_pasture, "moves": moves,
            "checks": checks, "gmd": gmd, "lot_by_id": {l.id: l for l in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id)}}


def _lot_ua(ctx, lot_id, today) -> float:
    return sum(herd.ua_of(a, today, ctx["kg"]) for a in ctx["lot_heads"].get(lot_id, []))


def _intervals(ctx, today: date) -> dict[int, list[dict]]:
    """Períodos com gado de cada pasto: [{start, end (None = até hoje), lot}] a partir das trocas de pasto."""
    out: dict[int, list[dict]] = defaultdict(list)
    names = {k: v.name for k, v in ctx["lot_by_id"].items()}
    for m in ctx["moves"]:
        label = names.get(m.lot_id, "Animais")
        if m.from_pasture_id:
            iv = out[m.from_pasture_id]
            if iv and iv[-1]["end"] is None:
                iv[-1]["end"] = m.move_date
            else:
                iv.append({"start": None, "end": m.move_date, "lot": label})
        if m.to_pasture_id:
            iv = out[m.to_pasture_id]
            if not (iv and iv[-1]["end"] is None):
                iv.append({"start": m.move_date, "end": None, "lot": label})
    for p in ctx["pastures"]:
        slot = ctx["load"].get(p.id)
        iv = out[p.id]
        occupied = bool(slot and slot["heads"])
        if occupied:
            since = min((l.pasture_since for l in slot["lots"] if l.pasture_since), default=None)
            label = ", ".join(l.name for l in slot["lots"]) or "Animais"
            if iv and iv[-1]["end"] is None:
                iv[-1]["lot"] = label
                if since and iv[-1]["start"] and since > iv[-1]["start"]:
                    iv[-1]["start"] = since
            else:
                iv.append({"start": since, "end": None, "lot": label})
        elif iv and iv[-1]["end"] is None:
            iv[-1]["end"] = today
    return out


def _state(p: LivestockPasture, ctx, iv: list[dict], today: date) -> dict:
    g = grass_info(p, today)
    slot = ctx["load"].get(p.id) or {"heads": 0, "ua": 0.0, "lots": []}
    area = float(p.area_ha or 0)
    cap = float(p.capacity_ua_ha) if p.capacity_ua_ha is not None else None
    rate = slot["ua"] / area if area and slot["heads"] else None
    checks = ctx["checks"].get(p.id, [])
    last_check = checks[-1] if checks else None
    st = {"id": p.id, "name": p.name, "grass": g["name"], "g": g, "area": area, "area_text": f"{herd.fmt_num(area, 0 if area >= 10 else 1)} ha" if area else "sem área",
          "water": p.water or "", "cap": cap, "heads": slot["heads"], "ua": slot["ua"], "rate": rate, "lots": slot["lots"],
          "check": last_check, "deferred": p.deferred_until if p.deferred_until and p.deferred_until >= today else None}
    cur = iv[-1] if iv and iv[-1]["end"] is None else None
    if slot["heads"]:
        since = cur["start"] if cur and cur["start"] else None
        days = (today - since).days if since else None
        st.update(kind="ocupado", since=since, days=days)
        if g["continuous"]:
            st.update(key="continuo", label="Ocupado", sub="pastejo contínuo", color="#446A36", pct=100, exit=None)
        else:
            exit_day = since + timedelta(days=g["occ"]) if since else None
            late = days is not None and days > g["occ"]
            st.update(exit=exit_day, late=late)
            if late:
                st.update(key="passou", label="Passou do ponto", sub=f"{days} de {g['occ']} dias ocupado", color="#B42318", pct=100)
            else:
                st.update(key="ocupado", label="Ocupado", sub=f"{days} de {g['occ']} dias" if days is not None else "desde quando? registre a troca",
                          color="#D18A00" if rate and cap and rate > cap else "#446A36", pct=round((days or 0) / g["occ"] * 100))
    else:
        last_exit = max((i["end"] for i in iv if i["end"]), default=None)
        rest = (today - last_exit).days if last_exit else None
        ready_on = last_exit + timedelta(days=g["rest"]) if last_exit else today
        st.update(kind="vazio", last_exit=last_exit, rest=rest, ready_on=ready_on)
        if st["deferred"]:
            st.update(key="vedado", label="Vedado", sub=f"até {_d(st['deferred'])} · para a seca", color="#8A5A00", pct=12)
        elif rest is None or rest >= g["rest"]:
            st.update(key="pronto", label="Pronto", sub=f"descansou {rest} dias" if rest is not None else "sem uso registrado", color="#1F7A3A", pct=100)
        else:
            st.update(key="descanso", label="Descansando", sub=f"{rest} de {g['rest']} dias", color="#1F5FA8", pct=round(rest / g["rest"] * 100))
    if last_check:
        st["height"] = float(last_check.height_cm)
        st["height_text"] = f"{herd.fmt_num(st['height'], 0)} cm"
        st["height_day"] = _d(last_check.check_date)
    return st


def _fits(st, ua: float) -> float | None:
    return ua / st["area"] if st["area"] else None


def destinations(states: list[dict], ua: float, today: date, exclude: int | None = None, when: date | None = None) -> list[dict]:
    """Pastos em ordem: pronto, cabe o lote (UA/ha), tem água e mais descanso."""
    when = when or today
    out = []
    for st in states:
        if st["id"] == exclude or st["kind"] != "vazio":
            continue
        rate = _fits(st, ua)
        cap = st["cap"]
        ready = st["key"] == "pronto" or (st["key"] == "descanso" and st["ready_on"] <= when)
        fits = rate is None or cap is None or rate <= cap + 1e-9
        tags = []
        if st["deferred"]:
            tags.append(("m", f"vedado até {_d(st['deferred'])}"))
        elif ready:
            tags.append(("g", f"descansou {st['rest']} dias" if st.get("rest") is not None else "sem uso registrado"))
        else:
            tags.append(("w", f"faltam {(st['ready_on'] - when).days} dias de descanso"))
        if rate is not None and cap is not None and not fits:
            tags.append(("w", f"não cabe: {herd.fmt_num(rate, 1)} UA/ha"))
        if st.get("height"):
            tags.append(("m", f"capim {st['height_text']}"))
        score = (0 if st["deferred"] is None else 9) + (0 if ready else 3) + (0 if fits else 2) + (0 if st["water"] else 1)
        out.append({"id": st["id"], "name": st["name"], "sub": " · ".join(x for x in (st["grass"], st["area_text"], st["water"]) if x),
                    "rate": rate, "rate_text": f"{herd.fmt_num(rate, 1)} UA/ha" if rate is not None else "—",
                    "cap_text": f"aguenta {herd.fmt_num(cap, 1)}" if cap is not None else "sem capacidade", "ready": ready, "fits": fits,
                    "off": bool(st["deferred"]), "tags": [{"tone": t, "text": x} for t, x in tags], "score": score, "rest": st.get("rest") or 0})
    out.sort(key=lambda d: (d["score"], -d["rest"]))
    if out and not out[0]["off"] and out[0]["ready"] and out[0]["fits"]:
        out[0]["tags"].insert(0, {"tone": "g", "text": "Recomendado"})
        out[0]["best"] = True
    return out


# ---------------------------------------------------------------- rodízio
def rotation(db: Session, farm: Farm, today: date) -> dict:
    ctx = _context(db, farm, today)
    ivs = _intervals(ctx, today)
    states = [_state(p, ctx, ivs.get(p.id, []), today) for p in ctx["pastures"]]
    by_id = {s["id"]: s for s in states}

    # plano dos próximos 30 dias: cada lote sai pelo tempo do capim e vai para o melhor pasto pronto naquele dia
    plan, reserved = [], set()
    horizon = today + timedelta(days=WINDOW_DAYS - WINDOW_BACK)
    leaving = sorted([s for s in states if s["kind"] == "ocupado" and s.get("exit") and s["lots"]], key=lambda s: s["exit"])
    sim = {s["id"]: dict(s) for s in states}
    for s in leaving:
        day = max(s["exit"], today)
        if day > horizon:
            continue
        for lot in s["lots"]:
            ua = _lot_ua(ctx, lot.id, today)
            cands = [d for d in destinations(list(sim.values()), ua, today, exclude=s["id"], when=day)
                     if d["ready"] and d["fits"] and not d["off"] and d["id"] not in reserved]
            dest = cands[0] if cands else None
            plan.append({"day": day, "day_text": "Hoje" if day <= today else _d(day), "lot_id": lot.id, "lot": lot.name, "from_id": s["id"], "from": s["name"],
                         "to_id": dest["id"] if dest else None, "to": dest["name"] if dest else None,
                         "sub": (f"{s['name']} descansa até {_d(day + timedelta(days=s['g']['rest']))}" if dest
                                 else "nenhum pasto pronto que caiba o lote: veja a lotação ou abra um pasto vedado")})
            if dest:
                reserved.add(dest["id"])
                d_occ = by_id[dest["id"]]["g"]["occ"]
                plan[-1]["until"] = day + timedelta(days=d_occ)
        sim[s["id"]].update(kind="vazio", key="descanso", rest=0, last_exit=day, ready_on=day + timedelta(days=s["g"]["rest"]), deferred=None)

    # para mover
    todo = []
    sug = {p["from_id"]: p for p in plan}
    for s in states:
        if s["kind"] != "ocupado":
            continue
        lots = s["lots"]
        lot_txt = ", ".join(l.name for l in lots) or "Animais avulsos"
        heads = _plural(s["heads"], "cabeça", "cabeças")
        g = s["g"]
        p = sug.get(s["id"])
        go = [{"tone": "t-ok", "icon": "arrow", "text": f"Ir para o {p['to']}"}] if p and p.get("to") else []
        if s.get("late"):
            whys = [{"tone": "t-err", "icon": "clock", "text": f"Passou {s['days'] - g['occ']} {'dia' if s['days'] - g['occ'] == 1 else 'dias'}"}]
            if s.get("height") and g["hout"] and s["check"].check_date >= (s["since"] or today) and s["height"] < g["hout"]:
                whys.append({"tone": "t-warn", "icon": "ruler", "text": f"Capim com {s['height_text']} (sair com {g['hout']})"})
            todo.append({"kind": "sair", "rank": 0, "pasture_id": s["id"], "lot_id": lots[0].id if lots else None, "av": _av(lot_txt),
                         "title": f"{lot_txt} · sair do {s['name']}", "sub": f"{heads} · {s['days']} dias no pasto · {g['name']} aguenta até {g['occ']}",
                         "why": whys + go, "when": "Atrasado", "when_sub": f"desde {_d(s['exit'])}", "tone": "late"})
        elif s.get("exit") and (s["exit"] - today).days <= 3:
            left = (s["exit"] - today).days
            todo.append({"kind": "sair", "rank": 1, "pasture_id": s["id"], "lot_id": lots[0].id if lots else None, "av": _av(lot_txt),
                         "title": f"{lot_txt} · sair do {s['name']}", "sub": f"{heads} · {s['days']} de {g['occ']} dias · {g['name']}",
                         "why": [{"tone": "t-info", "icon": "clock", "text": "Sai hoje" if left <= 0 else f"Sai em {left} {'dia' if left == 1 else 'dias'}"}] + go,
                         "when": "Hoje" if left <= 0 else _d(s["exit"]), "when_sub": "pelo tempo do capim" if left <= 0 else f"em {left} {'dia' if left == 1 else 'dias'}",
                         "tone": "soon"})
        if s["rate"] and s["cap"] and s["rate"] > s["cap"] + 1e-9:
            todo.append({"kind": "lotacao", "rank": 2, "pasture_id": s["id"], "lot_id": lots[0].id if lots else None, "av": _av(lot_txt),
                         "title": f"{lot_txt} · lotação alta no {s['name']}", "sub": f"{heads} · {herd.fmt_num(s['rate'], 1)} UA/ha · o pasto aguenta {herd.fmt_num(s['cap'], 1)}",
                         "why": [{"tone": "t-warn", "icon": "alert", "text": "Capim baixa rápido"}, {"tone": "t-mute", "icon": "swap", "text": "Dividir o lote ou encurtar a ocupação"}],
                         "when": "Esta semana", "when_sub": "medir o capim", "tone": "soon"})
        stale = s["check"] is None or (today - s["check"].check_date).days > 30
        if stale and not any(t["pasture_id"] == s["id"] for t in todo):
            todo.append({"kind": "medir", "rank": 3, "pasture_id": s["id"], "lot_id": None, "av": _av(s["name"]), "title": f"{s['name']} · medir o capim",
                         "sub": f"{heads} · {g['name']} · {s['sub']}",
                         "why": [{"tone": "t-mute", "icon": "ruler", "text": f"Última medida há {(today - s['check'].check_date).days} dias" if s["check"] else "Nunca medido"}],
                         "when": "Quando puder", "when_sub": "leva 10 minutos", "tone": ""})
    for s in states:
        if s["key"] == "vedado":
            todo.append({"kind": "vedado", "rank": 4, "pasture_id": s["id"], "lot_id": None, "av": _av(s["name"]), "title": f"{s['name']} · vedado",
                         "sub": f"{s['area_text']} de {s['grass']} · sem gado desde {_d(s.get('last_exit'))}" if s.get("last_exit") else f"{s['area_text']} de {s['grass']}",
                         "why": [{"tone": "t-mute", "icon": "lock", "text": f"Abrir em {_d(s['deferred'])} para a seca"}],
                         "when": _d(s["deferred"]), "when_sub": f"em {(s['deferred'] - today).days} dias", "tone": ""})
    todo.sort(key=lambda t: t["rank"])

    # linhas da aba Pastos e painéis
    rows = []
    for s in sorted(states, key=lambda s: ["passou", "ocupado", "continuo", "pronto", "descanso", "vedado"].index(s["key"])):
        rows.append(_row(s, ctx, ivs.get(s["id"], []), states, today))
    occupied = [s for s in states if s["kind"] == "ocupado"]
    ready = [s for s in states if s["key"] == "pronto"]
    late = [s for s in states if s["key"] == "passou"]
    rests = [g for s in states for g in _gaps(ivs.get(s["id"], []))]
    area_occ = sum(s["area"] for s in occupied)
    ua_occ = sum(s["ua"] for s in occupied)
    sea = season(today)
    summary = {
        "occupied": len(occupied), "total": len(states), "occupied_sub": f"lotação média {herd.fmt_num(ua_occ / area_occ, 1)} UA/ha" if area_occ else "sem área nos pastos ocupados",
        "ready": len(ready), "ready_sub": ", ".join(s["name"] for s in ready[:3]) + ("…" if len(ready) > 3 else "") if ready else "nenhum agora",
        "late": len(late), "late_sub": (f"{late[0]['name']} · {late[0]['days'] - late[0]['g']['occ']} dias a mais" if len(late) == 1 else ", ".join(s["name"] for s in late[:3])) if late else "rodízio em dia",
        "rest": round(sum(rests) / len(rests)) if rests else None,
        "rest_sub": f"meta pelos capins: {round(sum(s['g']['rest'] for s in states) / len(states))}" if states else "",
    }
    deferred = [s for s in states if s["key"] == "vedado"]
    band = {"season": sea, "title": "Águas · o capim está crescendo rápido" if sea == "aguas" else "Seca · o capim cresce devagar",
            "sub": ("Ocupação curta e descanso de 25 a 35 dias, pelo capim." if sea == "aguas" else "Descanso 50% mais longo que nas águas; use o pasto vedado e o proteinado.")
                   + (f" {deferred[0]['name']} vedado até {_d(deferred[0]['deferred'])} para a seca." if deferred else "")}
    lots = []
    for l in ctx["lots"]:
        n = len(ctx["lot_heads"].get(l.id, []))
        if not n:
            continue
        st = by_id.get(l.pasture_id)
        ua = _lot_ua(ctx, l.id, today)
        days = st["days"] if st and st.get("days") is not None else None
        lots.append({"id": l.id, "name": l.name, "heads": n, "ua": round(ua, 1), "pasture_id": l.pasture_id,
                     "sub": f"{st['name']} · {'contínuo' if st['key'] == 'continuo' else (str(days) + ' dias' if days is not None else 'sem data')}" if st else "sem pasto",
                     "dest": [{k: v for k, v in d.items() if k != "score"} for d in destinations(states, ua, today, exclude=l.pasture_id)]})
    return {"band": band, "summary": summary, "todo": todo, "pastures": rows, "calendar": _calendar(states, ivs, plan, today), "plan": plan_view(plan, today),
            "lots": lots, "pasture_choices": [{"id": s["id"], "name": s["name"]} for s in states]}


def _av(text: str) -> str:
    parts = [w for w in text.replace("·", " ").split() if w[:1].isalnum()]
    return ((parts[0][:1] + (parts[1][:1] if len(parts) > 1 else parts[0][1:2])) if parts else "PS").upper()


def _gaps(iv: list[dict]) -> list[int]:
    """Dias de descanso entre um período com gado e o seguinte."""
    return [(b["start"] - a["end"]).days for a, b in zip(iv, iv[1:]) if a["end"] and b["start"] and b["start"] >= a["end"]]


def _rest_before(iv: list[dict]) -> int | None:
    cur = [i for i in iv if i["start"]]
    if len(cur) < 2:
        return None
    a, b = cur[-2], cur[-1]
    return (b["start"] - a["end"]).days if a["end"] and b["start"] and b["start"] >= a["end"] else None


def _row(s, ctx, iv, states, today) -> dict:
    g = s["g"]
    lots = s["lots"]
    lot_txt = ", ".join(f"{l.name} · {len(ctx['lot_heads'].get(l.id, []))} cab" for l in lots) or ("Animais avulsos" if s["heads"] else "—")
    cap = s["cap"]
    rate = s["rate"]
    r = {"id": s["id"], "name": s["name"], "grass": s["grass"], "area_text": s["area_text"], "water": s["water"], "key": s["key"], "label": s["label"],
         "sub": s["sub"], "color": s["color"], "pct": min(s["pct"], 100), "mark": round(g["occ"] / s["days"] * 100) if s["key"] == "passou" and s.get("days") else None,
         "lot": lot_txt, "rate_text": herd.fmt_num(rate, 1) if rate is not None else "—", "cap_text": f"aguenta {herd.fmt_num(cap, 1)}" if cap is not None else "",
         "rate_tone": ("bad" if s["key"] == "passou" else "warn") if rate and cap and rate > cap else "", "height": s.get("height_text", "—"),
         "height_day": s.get("height_day", ""), "occ": g["occ"], "rest": g["rest"], "custom": g["custom"], "continuous": g["continuous"],
         "deferred": s["deferred"].isoformat() if s["deferred"] else "", "hin": g["hin"], "hout": g["hout"], "grass_name": g["name"]}
    # painel
    pan = {"cycle": [], "heights": [], "mini": [], "sug": None, "fits": [], "history": []}
    if s["kind"] == "ocupado":
        since = s.get("since")
        pan["head"] = f"{s['area_text']}{' · ' + s['water'] if s['water'] else ''} · {', '.join(l.name for l in lots) or 'animais'} desde {_d(since)}"
        if not g["continuous"] and s.get("days") is not None:
            pan["cycle"].append({"label": "Ocupação", "pct": min(100, round(s["days"] / g["occ"] * 100)), "mark": r["mark"],
                                 "color": "#B42318" if s["key"] == "passou" else "#446A36", "text": f"{s['days']} de {g['occ']} dias", "tone": "bad" if s["key"] == "passou" else ""})
        rb = _rest_before(iv)
        if rb is not None:
            pan["cycle"].append({"label": "Descanso antes", "pct": min(100, round(rb / g["rest"] * 100)), "color": "#446A36", "text": f"{rb} dias",
                                 "tone": "ok" if rb >= g["rest"] else "warn"})
        checks = ctx["checks"].get(s["id"], [])
        entry = next((c for c in reversed(checks) if since and c.check_date <= since + timedelta(days=2) and c.moment in ("entrada", "medida")), None)
        if entry:
            pan["heights"].append({"label": "Entrou com", "value": herd.fmt_num(float(entry.height_cm), 0), "bad": False})
        if s.get("height") and (not entry or s["check"].id != entry.id):
            pan["heights"].append({"label": f"Última · {s['height_day']}", "value": herd.fmt_num(s["height"], 0), "bad": bool(g["hout"] and s["height"] < g["hout"])})
        if g["hout"]:
            pan["heights"].append({"label": "Sair com", "value": f"{g['hout']}–{g['hout'] + 5}" if g["hout"] >= 15 else str(g["hout"]), "bad": False})
        gm = [ctx["gmd"].get(l.id) for l in lots if ctx["gmd"].get(l.id) is not None]
        pan["mini"] = [{"label": "Agora", "value": f"{herd.fmt_num(rate, 1)} UA/ha" if rate is not None else "sem área"},
                       {"label": "Aguenta", "value": f"{herd.fmt_num(cap, 1)} UA/ha" if cap is not None else "—"},
                       {"label": "Ganho por dia", "value": f"{herd.fmt_num(sum(gm) / len(gm), 2)} kg" if gm else "—"}]
        if lots and not g["continuous"]:
            ua = sum(_lot_ua(ctx, l.id, today) for l in lots)
            d = [x for x in destinations(states, ua, today, exclude=s["id"]) if x["ready"] and x["fits"] and not x["off"]]
            if d:
                pan["sug"] = {"id": d[0]["id"], "name": d[0]["name"], "lot_id": lots[0].id, "sub": f"{d[0]['sub']} · cabe {lots[0].name if len(lots) == 1 else 'o lote'} com {d[0]['rate_text']}",
                              "chips": [t["text"] for t in d[0]["tags"] if t["text"] != "Recomendado"]}
    else:
        pan["head"] = f"{s['area_text']}{' · ' + s['water'] if s['water'] else ''} · " + (f"sem gado desde {_d(s['last_exit'])}" if s.get("last_exit") else "sem uso registrado")
        if s["key"] == "pronto":
            pan["due"] = {"tone": "ok", "icon": "check", "title": "Pronto para receber",
                          "sub": f"Descansou {s['rest']} dias ({g['name']}: {g['rest']})" + (f" · capim com {s['height_text']} em {s['height_day']}" if s.get("height") else "") if s.get("rest") is not None
                          else "Sem troca registrada: confira o capim antes de levar o gado"}
        elif s["key"] == "descanso":
            pan["due"] = {"tone": "info", "icon": "clock", "title": f"Pronto em {_d(s['ready_on'])}", "sub": f"Descansou {s['rest']} de {g['rest']} dias ({g['name']})"}
        else:
            pan["due"] = {"tone": "warn", "icon": "lock", "title": f"Vedado até {_d(s['deferred'], True)}", "sub": "Guardado para a seca: não aparece como destino até lá"}
        for l in ctx["lots"]:
            n = len(ctx["lot_heads"].get(l.id, []))
            if not n or l.pasture_id == s["id"]:
                continue
            rr = _fits(s, _lot_ua(ctx, l.id, today))
            if rr is not None:
                pan["fits"].append({"name": l.name, "text": f"{herd.fmt_num(rr, 1)} UA/ha", "pct": max(4, min(100, round(rr / (cap or 2.5) * 75))),
                                    "over": bool(cap and rr > cap)})
        pan["cap_note"] = f"Aguenta até {herd.fmt_num(cap, 1)} UA/ha." if cap is not None else "Cadastre a capacidade do pasto para ver se o lote cabe."
    hist = []
    checks = ctx["checks"].get(s["id"], [])
    for i in reversed([i for i in iv if i["end"] and i["start"]][-3:]):
        out_h = next((c for c in checks if c.moment == "saida" and abs((c.check_date - i["end"]).days) <= 1), None)
        hist.append({"when": f"{_d(i['start'])}–{_d(i['end'])}", "lot": i["lot"], "sub": f"{(i['end'] - i['start']).days} dias"
                     + (f" · saiu com {herd.fmt_num(float(out_h.height_cm), 0)} cm" if out_h else ""),
                     "tone": "warn" if out_h and g["hout"] and float(out_h.height_cm) < g["hout"] else ""})
    pan["history"] = hist
    r["pan"] = pan
    return r


def _calendar(states, ivs, plan, today: date) -> dict:
    start = today - timedelta(days=WINDOW_BACK)
    end = start + timedelta(days=WINDOW_DAYS)

    def pos(d: date) -> float:
        return max(0.0, min(WINDOW_DAYS, (d - start).days)) / WINDOW_DAYS * 100

    rows = []
    planned = defaultdict(list)
    for p in plan:
        if p.get("to_id"):
            planned[p["to_id"]].append((p["day"], p["until"], p["lot"]))
    for s in states:
        segs = []
        for i in ivs.get(s["id"], []):
            a = i["start"] or start
            b = i["end"] or today
            if b < start or a > end:
                continue
            if i["end"] is None and s.get("exit") and not s["g"]["continuous"] and s["exit"] < today:
                segs.append(("o", a, s["exit"], i["lot"]))
                segs.append(("x", s["exit"], today, f"+{(today - s['exit']).days} d"))
            else:
                segs.append(("o", a, b, i["lot"] + (" · pastejo contínuo" if s["g"]["continuous"] else "")))
            if i["end"] is None:
                if s["g"]["continuous"]:
                    segs.append(("o", today, end, ""))
                elif s.get("exit"):
                    out_day = max(s["exit"], today)
                    if out_day > today:
                        segs.append(("p", today, out_day, ""))
                    segs.append(("r", out_day, min(end, out_day + timedelta(days=s["g"]["rest"])), f"descanso até {_d(out_day + timedelta(days=s['g']['rest']))}"))
        for a, b, lot in planned.get(s["id"], []):
            segs.append(("p", a, min(b, end), f"{lot} (sugerido)"))
        if s["key"] == "vedado":
            segs.append(("v", today, min(end, s["deferred"]), f"vedado para a seca · abre em {_d(s['deferred'])}"))
        # descanso: os buracos entre os períodos com gado
        segs.sort(key=lambda x: x[1])
        filled, cur = [], start
        for k, a, b, t in segs:
            if a > cur:
                filled.append(("r", cur, a, "descansando" if (a - cur).days >= 7 else ""))
            filled.append((k, a, b, t))
            cur = max(cur, b)
        if cur < end and s["kind"] != "ocupado":
            filled.append(("r", cur, end, "descansando" if (end - cur).days >= 7 else ""))
        rows.append({"name": s["name"], "sub": f"{s['grass']} · {s['area_text']}",
                     "segs": [{"k": k, "l": round(pos(a), 2), "w": round(max(pos(b) - pos(a) - 0.3, 0.6), 2), "t": t} for k, a, b, t in filled if pos(b) - pos(a) >= 0.4]})
    labels = [_d(start + timedelta(days=7 * i)) for i in range(8)]
    return {"rows": rows, "labels": labels, "now": round(pos(today), 2), "range": f"De {_d(start)} a {_d(end)}"}


def plan_view(plan, today) -> list[dict]:
    return [{"day": p["day_text"], "title": f"{p['lot']} → {p['to']}" if p.get("to") else f"{p['lot']} sai do {p['from']}", "sub": p["sub"],
             "lot_id": p["lot_id"], "to_id": p.get("to_id"), "today": p["day"] <= today} for p in sorted(plan, key=lambda p: p["day"])]


def move(db: Session, farm: Farm, payload: dict, user_id, today: date, *, confirm: bool) -> dict:
    lot = herd._get(db, LivestockLot, farm, payload.get("lot_id"), "Escolha o lote.")
    dest = herd._get(db, LivestockPasture, farm, payload.get("to_pasture_id"), "Escolha o pasto de destino.")
    if dest.deferred_until and dest.deferred_until >= today and not payload.get("open_deferred"):
        raise HerdError(f"O {dest.name} está vedado até {_d(dest.deferred_until, True)}. Para abrir antes, ajuste o pasto em Pastos.")
    day = herd.parse_day(payload.get("date") or today)
    height = herd._num(payload.get("height_cm"), "a altura do capim")
    if height is not None and not 0 < height <= 300:
        raise HerdError("A altura do capim vai de 1 a 300 cm.")
    from_p = db.get(LivestockPasture, lot.pasture_id) if lot.pasture_id else None
    res = herd.movement(db, farm, {"kind": "troca_pasto", "lot_id": lot.id, "to_pasture_id": dest.id, "date": day.isoformat()}, user_id, today, confirm=confirm)
    if not confirm:
        g_from = grass_info(from_p, today) if from_p else None
        g_to = grass_info(dest, today)
        extra = []
        if from_p:
            since = lot.pasture_since
            extra.append({"icon": "clock", "tone": "info", "label": from_p.name,
                          "sub": (f"{(day - since).days} dias com gado · " if since else "") + "entra em descanso",
                          "value": f"até {_d(day + timedelta(days=g_from['rest']))}"})
        ctx_ua = sum(herd.ua_of(a, today, herd.last_weights(db, farm.id)) for a in herd._active(db, farm) if a.lot_id == lot.id)
        area = float(dest.area_ha or 0)
        before = sum(herd.ua_of(a, today) for a in herd._active(db, farm) if a.pasture_id == dest.id)
        extra.append({"icon": "grass", "tone": "green", "label": dest.name, "sub": f"recebe {_plural(len([a for a in herd._active(db, farm) if a.lot_id == lot.id]), 'cabeça', 'cabeças')} · {herd.fmt_num(ctx_ua, 0)} UA",
                      "before": herd.fmt_num(before / area, 1) if area else "—", "value": herd.fmt_num((before + ctx_ua) / area, 1) if area else "—", "unit": "UA/ha"})
        if not g_to["continuous"]:
            extra.append({"icon": "calendar", "tone": "mute", "label": f"Sair do {dest.name}", "sub": f"pelo tempo do capim ({g_to['occ']} dias)",
                          "value": f"até {_d(day + timedelta(days=g_to['occ']))}"})
        if height is not None and from_p:
            extra.append({"icon": "ruler", "tone": "mute", "label": "Altura na saída", "sub": from_p.name, "value": f"{herd.fmt_num(height, 0)} cm"})
        res["impact"] = extra
        return res
    if height is not None and from_p:
        db.add(LivestockPastureCheck(organization_id=farm.organization_id, farm_id=farm.id, pasture_id=from_p.id, check_date=day, height_cm=height,
                                     moment="saida", created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    return res


def measure(db: Session, farm: Farm, payload: dict, user_id, today: date) -> dict:
    p = herd._get(db, LivestockPasture, farm, payload.get("pasture_id"), "Escolha o pasto.")
    h = herd._num(payload.get("height_cm"), "a altura do capim")
    if h is None or not 0 < h <= 300:
        raise HerdError("Informe a altura do capim em cm (de 1 a 300).")
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise HerdError("A data não pode ser depois de hoje.")
    db.add(LivestockPastureCheck(organization_id=farm.organization_id, farm_id=farm.id, pasture_id=p.id, check_date=day, height_cm=h,
                                 moment="medida", created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    g = grass_info(p, today)
    tip = ""
    if g["hout"] and h < g["hout"]:
        tip = f" Abaixo de {g['hout']} cm: hora de tirar o gado."
    elif g["hin"] and h >= g["hin"]:
        tip = " No ponto de entrar com o gado."
    return {"message": f"{p.name}: capim com {herd.fmt_num(h, 0)} cm.{tip}"}


def save_times(db: Session, farm: Farm, payload: dict, today: date) -> dict:
    p = herd._get(db, LivestockPasture, farm, payload.get("pasture_id"), "Escolha o pasto.")

    def days(key, label):
        v = herd._num(payload.get(key), label)
        if v is None:
            return None
        if not 1 <= v <= 365:
            raise HerdError(f"{label[0].upper() + label[1:]} vai de 1 a 365 dias.")
        return int(v)

    p.occupation_days = days("occupation_days", "o tempo de ocupação")
    p.rest_days = days("rest_days", "o tempo de descanso")
    p.continuous = bool(payload.get("continuous"))
    raw = payload.get("deferred_until")
    p.deferred_until = herd.parse_day(raw, "a data da vedação") if raw else None
    if p.deferred_until and p.deferred_until < today:
        raise HerdError("A vedação precisa terminar depois de hoje.")
    p.version = (p.version or 1) + 1
    p.updated_at = herd._now()
    return {"message": f"{p.name} atualizado."}


# ---------------------------------------------------------------- cocho
def _kg_per_unit(unit: str | None, pack_kg) -> float | None:
    u = (unit or "").strip().lower()
    if u in KG:
        return KG[u]
    return float(pack_kg) if pack_kg else None


def _plan_kg(plan: LivestockFeedPlan, avg_kg: float | None) -> float:
    """kg por cabeça por dia previstos no plano."""
    amount = float(plan.amount)
    if plan.mode == "g_kg":
        return amount * (avg_kg or 350.0) / 1000
    return amount / 1000


def _plan_text(plan: LivestockFeedPlan, avg_kg) -> str:
    if plan.mode == "g_kg":
        return f"{herd.fmt_num(float(plan.amount), 1 if float(plan.amount) % 1 else 0)} g por kg de peso"
    return f"{herd.fmt_num(float(plan.amount), 0)} g por dia"


def _g(kg: float) -> str:
    return f"{herd.fmt_num(kg * 1000, 0)} g" if kg < 1 else f"{herd.fmt_num(kg, 2)} kg"


def feeding(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    lots = herd._lots(db, farm)
    members = defaultdict(list)
    for a in animals:
        members[a.lot_id].append(a)
    pastures = {p.id: p for p in herd._pastures(db, farm, only_active=False)}
    plans = {p.lot_id: p for p in db.query(LivestockFeedPlan).filter(LivestockFeedPlan.farm_id == farm.id, LivestockFeedPlan.is_active.is_(True))}
    feeds = (db.query(LivestockFeeding).filter(LivestockFeeding.farm_id == farm.id).order_by(LivestockFeeding.feed_date, LivestockFeeding.id).all())
    stock = {p["input_id"]: p for p in health.stock_products(db, farm, today)}
    by_lot = defaultdict(list)
    for f in feeds:
        by_lot[f.lot_id].append(f)
    need_by_input = defaultdict(float)
    rows, todo = [], []
    for l in lots:
        heads = len(members.get(l.id, []))
        plan = plans.get(l.id)
        fs = by_lot.get(l.id, [])
        if not heads and not plan and not fs:
            continue
        ws = [kg[a.id][1] for a in members.get(l.id, []) if a.id in kg]
        avg = sum(ws) / len(ws) if ws else None
        goal = _plan_kg(plan, avg) if plan else None
        if plan and heads:
            need_by_input[plan.input_id] += goal * heads
        # consumo entre abastecimentos do mesmo produto
        cons = []
        for a, b in zip(fs, fs[1:]):
            days = (b.feed_date - a.feed_date).days
            if days > 0 and a.heads and a.input_id == b.input_id:
                cons.append({"day": _d(a.feed_date), "kg": float(a.kg) / a.heads / days})
        last = fs[-1] if fs else None
        due = None
        if last and last.heads:
            per_day = (goal * last.heads) if goal else ((cons[-1]["kg"] * last.heads) if cons else None)
            if per_day:
                due = last.feed_date + timedelta(days=max(1, round(float(last.kg) / per_day)))
        now = cons[-1]["kg"] if cons else None
        ratio = now / goal if (now is not None and goal) else None
        name = plan.input_catalog.name if plan and plan.input_catalog else (last.input_catalog.name if last and last.input_catalog else "—")
        month_cost = sum(float(f.cost or 0) for f in fs if f.feed_date.year == today.year and f.feed_date.month == today.month)
        cost_day = None
        if fs:
            recent = [f for f in fs if (today - f.feed_date).days <= 60]
            span = max(((today - recent[0].feed_date).days if recent else 0), 1)
            if recent and heads:
                cost_day = sum(float(f.cost or 0) for f in recent[:-1]) / heads / span if len(recent) > 1 else None
        p = pastures.get(l.pasture_id)
        st = stock.get(plan.input_id) if plan else None
        kpu = _kg_per_unit(st["unit"] if st else None, plan.pack_kg if plan else None) if plan else None
        stock_kg = st["available"] * kpu if st and kpu else None
        row = {"id": l.id, "name": l.name, "heads": heads, "sub": f"{p.name + ' · ' if p else ''}{_plural(heads, 'cabeça', 'cabeças')}",
               "avg": f"{herd.fmt_num(avg, 0)} kg em média" if avg else "sem peso", "product": name,
               "plan": _plan_text(plan, avg) if plan else "sem plano", "plan_sub": f"{_g(goal)} por dia" if plan and plan.mode == "g_kg" else "",
               "goal": goal, "goal_text": _g(goal) if goal else "", "now": now, "now_text": _g(now) if now is not None else "—",
               "tone": ("bad" if ratio < 0.7 else ("warn" if ratio > 1.15 else "good")) if ratio is not None else "",
               "now_sub": ("metade" if ratio < 0.55 else "abaixo" if ratio < 0.7 else f"{round((ratio - 1) * 100)}% acima" if ratio > 1.15 else "no ponto") if ratio is not None else "",
               "cost_day": health.money(cost_day) if cost_day else "—", "month_cost": month_cost,
               "due": due.isoformat() if due else "", "due_text": ("Hoje" if due and due <= today else _d(due)) if due else "—",
               "last": f"{herd.fmt_num(float(last.quantity), 0)} {last.unit} em {_d(last.feed_date)}" if last else "nenhum abastecimento",
               "plan_id": plan.id if plan else None, "input_id": plan.input_id if plan else (last.input_id if last else None),
               "mode": plan.mode if plan else "g_cab", "amount": float(plan.amount) if plan else None, "pack_kg": float(plan.pack_kg) if plan and plan.pack_kg else None,
               "stock": st["available_text"] if st else "sem estoque", "stock_kg": stock_kg,
               "bars": [{"day": c["day"], "kg": c["kg"], "text": _g(c["kg"])} for c in cons[-5:]],
               "plan_since": _d(plan.starts_on) if plan else ""}
        rows.append(row)
        if due and (due - today).days <= 0 and heads:
            todo.append({"rank": 0, "lot_id": l.id, "av": _av(l.name), "title": f"{l.name} · cocho vazio",
                         "sub": f"{row['sub']} · {row['last']}",
                         "why": [{"tone": "t-warn", "icon": "bucket", "text": "Cocho vazio hoje" if due == today else f"Vazio desde {_d(due)}"}]
                         + ([{"tone": "t-warn", "icon": "trend", "text": f"Comendo {row['now_text']} (meta {row['goal_text']})"}] if row["tone"] == "warn" else []),
                         "when": "Hoje" if due == today else "Atrasado", "when_sub": "abastecer" if due == today else f"há {(today - due).days} dias", "tone": "late"})
        elif due and (due - today).days <= 3 and heads:
            todo.append({"rank": 1, "lot_id": l.id, "av": _av(l.name), "title": f"{l.name} · abastecer", "sub": f"{row['sub']} · {row['last']}",
                         "why": [{"tone": "t-info", "icon": "bucket", "text": f"Acaba em {(due - today).days} {'dia' if (due - today).days == 1 else 'dias'}"}],
                         "when": _d(due), "when_sub": f"em {(due - today).days} dias", "tone": "soon"})
        elif plan and not fs and heads:
            todo.append({"rank": 1, "lot_id": l.id, "av": _av(l.name), "title": f"{l.name} · primeiro abastecimento", "sub": f"{row['sub']} · plano: {row['plan']}",
                         "why": [{"tone": "t-info", "icon": "bucket", "text": "Registrar o que foi no cocho"}], "when": "Hoje", "when_sub": "para contar o consumo", "tone": "soon"})
        if row["tone"] == "bad":
            todo.append({"rank": 2, "lot_id": l.id, "av": _av(l.name), "title": f"{l.name} · comendo pouco", "sub": f"{row['sub']} · {row['now_text']} por dia (meta {row['goal_text']})",
                         "why": [{"tone": "t-err", "icon": "alert", "text": "Metade do planejado" if ratio < 0.55 else "Abaixo do planejado"},
                                 {"tone": "t-mute", "icon": "drop", "text": "Cocho molhou? Falta água perto?"}],
                         "when": "Conferir", "when_sub": f"desde {_d(fs[-2].feed_date)}" if len(fs) > 1 else "", "tone": "late"})
    # estoque dos produtos dos planos
    low = []
    for input_id, need in need_by_input.items():
        st = stock.get(input_id)
        plan = next((p for p in plans.values() if p.input_id == input_id), None)
        kpu = _kg_per_unit(st["unit"] if st else None, plan.pack_kg if plan else None)
        if not need:
            continue
        avail_kg = (st["available"] * kpu) if st and kpu else 0.0
        days_left = avail_kg / need if kpu or not st else None
        name = st["name"] if st else (plan.input_catalog.name if plan and plan.input_catalog else "Produto")
        if days_left is not None:
            low.append({"name": name, "days": days_left, "stock": st["available_text"] if st else "0", "need": need, "kpu": kpu, "unit": st["unit"] if st else ""})
            if days_left < 15:
                month = need * 30 / kpu if kpu else None
                todo.append({"rank": 3, "lot_id": None, "input_id": input_id, "av": _av(name), "title": f"{name} · estoque baixo",
                             "sub": f"{st['available_text'] if st else 'acabou'} · gasto de {herd.fmt_num(need / kpu, 1) if kpu else '?'} {st['unit'] if st else ''} por dia",
                             "why": [{"tone": "t-warn" if days_left >= 1 else "t-err", "icon": "box", "text": f"Acaba em {int(days_left)} dias" if days_left >= 1 else "Acabou"}]
                             + ([{"tone": "t-mute", "icon": "cart", "text": f"Comprar {herd.fmt_num(month, 0)} {st['unit'] if st else ''} para o mês"}] if month else []),
                             "when": _d(today + timedelta(days=int(days_left))) if days_left >= 1 else "Hoje", "when_sub": "pedir agora", "tone": "soon"})
    todo.sort(key=lambda t: t["rank"])
    month_cost = sum(float(f.cost or 0) for f in feeds if f.feed_date.year == today.year and f.feed_date.month == today.month)
    heads_fed = sum(r["heads"] for r in rows if r["plan_id"]) or sum(len(v) for v in members.values())
    measured = [r for r in rows if r["tone"]]
    ok = [r for r in measured if r["tone"] == "good"]
    off = [r for r in measured if r["tone"] != "good"]
    shortest = min(low, key=lambda x: x["days"]) if low else None
    due_today = [t for t in todo if t["rank"] == 0]
    summary = {
        "month": health.money(month_cost), "month_sub": f"{health.money(month_cost / max(heads_fed, 1) / max(today.day, 1))} por cabeça/dia" if month_cost else "nenhum abastecimento no mês",
        "ok": len(ok), "measured": len(measured),
        "ok_sub": " · ".join(f"{r['name']} {'abaixo' if r['tone'] == 'bad' else 'acima'}" for r in off[:2]) or ("todos no ponto" if measured else "abasteça duas vezes para medir"),
        "stock_days": int(shortest["days"]) if shortest else None, "stock_name": shortest["name"] if shortest else "",
        "stock_sub": f"{shortest['stock']} · comprar até {_d(today + timedelta(days=max(int(shortest['days']) - 3, 0)))}" if shortest else "cadastre o plano dos lotes",
        "today": len(due_today), "today_sub": " e ".join(t["title"].split(" · ")[0] for t in due_today[:2]) if due_today else "nenhum cocho vazio",
    }
    hist = [{"id": f.id, "day": _d(f.feed_date), "lot": f.lot.name if f.lot else "—", "product": f.input_catalog.name if f.input_catalog else "—",
             "qty": f"{herd.fmt_num(float(f.quantity), 2 if float(f.quantity) % 1 else 0)} {f.unit}", "kg": f"{herd.fmt_num(float(f.kg), 0)} kg",
             "cost": health.money(float(f.cost or 0)), "left": LEFTOVERS.get(f.leftover or "", ""), "heads": f.heads, "lot_id": f.lot_id}
            for f in reversed(feeds[-80:])]
    products = [{"input_id": p["input_id"], "name": p["name"], "unit": p["unit"], "available": p["available"], "available_text": p["available_text"],
                 "unit_cost": p["unit_cost"], "kg": KG.get((p["unit"] or "").lower())}
                for p in stock.values() if _feedish(p)]
    return {"summary": summary, "todo": todo, "lots": rows, "history": hist, "products": products, "leftovers": [{"key": k, "label": v} for k, v in LEFTOVERS.items()],
            "season": season(today)}


def _feedish(p: dict) -> bool:
    text = f"{p['name']} {p.get('category') or ''}".lower()
    if any(k in text for k in ("vacina", "vermíf", "ivermec", "sêmen", "semen", "hormô", "antibi", "implante")):
        return False
    return (p["unit"] or "").lower() in KG or any(k in text for k in ("sal", "prote", "raç", "rac", "nutri", "mineral", "milho", "silag", "farelo", "suplem", "sc", "saco"))


def save_plan(db: Session, farm: Farm, payload: dict, user_id, today: date) -> dict:
    lot = herd._get(db, LivestockLot, farm, payload.get("lot_id"), "Escolha o lote.")
    cur = db.query(LivestockFeedPlan).filter(LivestockFeedPlan.lot_id == lot.id, LivestockFeedPlan.is_active.is_(True)).all()
    if payload.get("remove"):
        for p in cur:
            p.is_active = False
            p.updated_at = herd._now()
        return {"message": f"{lot.name} ficou sem plano de cocho."}
    input_id = herd._opt_id(payload.get("input_id"))
    stock = {p["input_id"]: p for p in health.stock_products(db, farm, today)}
    if not input_id:
        raise HerdError("Escolha o produto do estoque.")
    mode = payload.get("mode") if payload.get("mode") in ("g_cab", "g_kg") else "g_cab"
    amount = herd._num(payload.get("amount"), "a quantidade")
    if amount is None or amount <= 0:
        raise HerdError("Informe quanto cada animal come (em g).")
    if mode == "g_kg" and amount > 30:
        raise HerdError("Em g por kg de peso o normal vai de 0,5 a 10 (ex.: proteinado 1 g por kg).")
    if mode == "g_cab" and amount > 20000:
        raise HerdError("Quantidade alta demais: informe em gramas por cabeça por dia.")
    st = stock.get(input_id)
    unit = st["unit"] if st else ""
    pack = herd._num(payload.get("pack_kg"), "o peso do saco")
    if _kg_per_unit(unit, pack) is None:
        raise HerdError(f"O estoque desse produto é em {unit or 'unidades'}: diga quantos kg tem cada {unit or 'unidade'}.")
    for p in cur:
        p.is_active = False
        p.updated_at = herd._now()
    db.add(LivestockFeedPlan(organization_id=farm.organization_id, farm_id=farm.id, lot_id=lot.id, input_id=input_id, mode=mode, amount=amount,
                             pack_kg=pack if (unit or "").lower() not in KG else None, starts_on=today, created_by_user_id=user_id,
                             created_at=herd._now(), updated_at=herd._now()))
    return {"message": f"Plano do cocho de {lot.name} salvo."}


def feed(db: Session, farm: Farm, payload: dict, user_id, today: date, *, confirm: bool) -> dict:
    lot = herd._get(db, LivestockLot, farm, payload.get("lot_id"), "Escolha o lote.")
    heads = sum(1 for a in herd._active(db, farm) if a.lot_id == lot.id)
    if not heads:
        raise HerdError(f"O lote {lot.name} está sem animais.")
    stock = {p["input_id"]: p for p in health.stock_products(db, farm, today)}
    product = stock.get(herd._opt_id(payload.get("input_id")) or 0)
    if product is None:
        raise HerdError("Escolha o produto do estoque. Se não aparece, lance a compra em Insumos.")
    qty = herd._num(payload.get("quantity"), "a quantidade")
    if qty is None or qty <= 0:
        raise HerdError(f"Informe quanto foi no cocho, em {product['unit']}.")
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise HerdError("A data não pode ser depois de hoje.")
    plan = db.query(LivestockFeedPlan).filter(LivestockFeedPlan.lot_id == lot.id, LivestockFeedPlan.is_active.is_(True)).first()
    kpu = _kg_per_unit(product["unit"], herd._num(payload.get("pack_kg"), "o peso do saco") or (plan.pack_kg if plan and plan.input_id == product["input_id"] else None))
    if kpu is None:
        raise HerdError(f"O estoque é em {product['unit']}: diga quantos kg tem cada {product['unit']} (no plano do lote).")
    kg_total = qty * kpu
    after = product["available"] - qty
    if after < -0.005:
        raise HerdError(f"Falta {product['name']} no estoque: precisa de {health.qty_text(qty, product['unit'])} e tem {product['available_text']}. Lance a compra em Insumos antes.")
    cost = round(qty * (product["unit_cost"] or 0), 2)
    prev = (db.query(LivestockFeeding).filter(LivestockFeeding.lot_id == lot.id, LivestockFeeding.feed_date <= day)
            .order_by(LivestockFeeding.feed_date.desc(), LivestockFeeding.id.desc()).first())
    members = [a for a in herd._active(db, farm) if a.lot_id == lot.id]
    kgw = herd.last_weights(db, farm.id, [a.id for a in members])
    avg = sum(v[1] for v in kgw.values()) / len(kgw) if kgw else None
    goal = _plan_kg(plan, avg) if plan else None
    lines = [{"icon": "box", "tone": "info", "label": f"{product['name']} no estoque", "sub": f"saída para {lot.name}",
              "before": health.qty_text(product["available"], product["unit"]).rsplit(" ", 1)[0], "value": health.qty_text(max(after, 0), product["unit"]).rsplit(" ", 1)[0],
              "unit": product["unit"]}]
    if prev and prev.input_id == product["input_id"] and (day - prev.feed_date).days > 0 and prev.heads:
        c = float(prev.kg) / prev.heads / (day - prev.feed_date).days
        lines.append({"icon": "trend", "tone": "warn" if goal and not 0.7 <= c / goal <= 1.15 else "ok", "label": f"Consumo desde {_d(prev.feed_date)}",
                      "sub": f"meta {_g(goal)} por cabeça" if goal else "sem plano para comparar", "value": _g(c), "unit": "por dia"})
    per_day = (goal or 0) * heads
    if per_day:
        lines.append({"icon": "calendar", "tone": "mute", "label": "Próximo abastecimento", "sub": "pelo consumo do plano",
                      "value": _d(day + timedelta(days=max(1, round(kg_total / per_day))))})
    lines.append({"icon": "coin", "tone": "green", "label": f"Custo do lote {lot.name}", "sub": "Custos do gado › Nutrição", "value": f"+ {health.money(cost)}"})
    if not confirm:
        return {"impact": lines, "kg": f"{herd.fmt_num(kg_total, 0)} kg", "cost": health.money(cost)}
    f = LivestockFeeding(organization_id=farm.organization_id, farm_id=farm.id, lot_id=lot.id, input_id=product["input_id"], feed_date=day, quantity=qty,
                         unit=product["unit"], kg=round(kg_total, 2), heads=heads, cost=cost, leftover=payload.get("leftover") if payload.get("leftover") in LEFTOVERS else None,
                         created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now())
    db.add(f)
    db.flush()
    out = _stock_out(db, farm, product, qty, day, f"Cocho · {lot.name}", f.id)
    db.flush()
    f.stock_output_id = out.id
    if out.total_cost:
        f.cost = round(float(out.total_cost), 2)
    return {"message": f"{herd.fmt_num(kg_total, 0)} kg de {product['name']} no cocho da {lot.name}."}


def _stock_out(db: Session, farm: Farm, product: dict, qty: float, day: date, note: str, ref_id: int):
    from app.services.forms import create_manual_stock_output  # import pesado: só quando grava

    out = create_manual_stock_output(
        FarmRepository(db),
        {"input_id": product["input_id"], "quantity": round(qty, 2), "unit": product["unit"], "farm_id": farm.id, "movement_date": day.isoformat(),
         "notes": note[:200], "origin": health.STOCK_ORIGIN},
        commit=False,
    )
    out.reference_type = FEED_REF
    out.reference_id = ref_id
    db.add(out)
    return out


def undo_feed(db: Session, farm: Farm, feed_id) -> dict:
    f = herd._get(db, LivestockFeeding, farm, feed_id, "Abastecimento não encontrado.")
    if f.stock_output_id:
        from app.services.maintenance_board import _restore_stock_output  # devolve o saldo aos lotes de compra e apaga a saída
        _restore_stock_output(db, f.stock_output_id)
    db.delete(f)
    return {"message": "Abastecimento desfeito: o produto voltou ao estoque."}
