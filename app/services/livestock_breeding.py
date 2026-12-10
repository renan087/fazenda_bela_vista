"""Pecuária (etapa 5): reprodução — estação de monta, IATF, monta com touro, diagnóstico de prenhez, partos e desmama.

Regras principais:
- A situação de cada fêmea sai do que aconteceu depois do último parto (o mais recente vale):
  protocolo começado → "Em protocolo" (ou "Com touro"); inseminação → "Inseminada";
  diagnóstico → "Prenhe", "Vazia" ou "Duvidosa". Sem nada: parida há menos de 40 dias, apta ou novilha leve.
- Parto previsto = inseminação + 290 dias (prenhez da IATF). Prenhez do touro: diagnóstico − dias de prenhez + 290,
  quando o veterinário diz os dias; sem isso fica "sem data".
- Fêmea apta para protocolo: parida há 40 dias ou mais, vazia ou novilha com 300 kg ou mais (sem pesagem entra com aviso).
- Os passos do protocolo viram itens de "Para fazer"; feitos no curral (ou marcados à mão) saem da lista.
- Vaca vazia em dois diagnósticos seguidos (sem parto entre eles) recebe a sugestão de descarte.
- Desmama no curral: peso, peso ajustado aos 205 dias (30 kg ao nascer quando não há peso de nascimento) e troca de lote.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import (LivestockAnimal, LivestockBreedingEvent, LivestockBreedingSeason, LivestockProtocol, LivestockSession,
                                  livestock_protocol_animals)
from app.services import livestock_health as health
from app.services import livestock_herd as herd

GESTATION_DAYS = 290
DG_AFTER_IA = 30
APT_AFTER_CALVING = 40
HEIFER_MIN_KG = 300.0
WEAN_MONTHS = 7
BIRTH_KG = 30.0
RESYNC_AFTER_IA = 22
DUBIOUS_REPEAT = 15
BULL_DG_AFTER = 45  # dias depois de tirar o touro

MODELS = {
    "3": {"label": "3 idas ao curral", "sub": "D0 · D8 · D10", "steps": [
        (0, "Colocar implante e benzoato", "protocolo"), (8, "Retirar implante · ECP e prostaglandina", "protocolo"),
        (10, "Inseminar", "inseminar"), (40, "Diagnóstico de prenhez", "diagnostico")]},
    "4": {"label": "4 idas ao curral", "sub": "D0 · D7 · D9 · D11", "steps": [
        (0, "Colocar implante e benzoato", "protocolo"), (7, "Retirar implante e prostaglandina", "protocolo"),
        (9, "ECP e eCG", "protocolo"), (11, "Inseminar", "inseminar"), (41, "Diagnóstico de prenhez", "diagnostico")]},
    "ressinc": {"label": "Ressincronização", "sub": "começa 22 dias depois da IA", "steps": [
        (0, "Colocar implante (ressincronização)", "protocolo"), (8, "Retirar implante · ECP e prostaglandina", "protocolo"),
        (10, "Inseminar", "inseminar"), (40, "Diagnóstico de prenhez", "diagnostico")]},
    "touro": {"label": "Monta com touro", "sub": "touro no lote até o fim da estação", "steps": []},
}
STATUS = {  # chave: (rótulo, tom, ordem no filtro)
    "prenhe": ("Prenhe", "pink"), "inseminada": ("Inseminada", "info"), "em_protocolo": ("Em protocolo", "warn"),
    "com_touro": ("Com touro", "brown"), "vazia": ("Vazia", "err"), "duvidosa": ("Duvidosa", "warn"),
    "parida": ("Parida, ainda não apta", "mute"), "apta": ("Apta", "ok"), "novilha_leve": ("Novilha abaixo de 300 kg", "mute"),
}
FILTERS = [("todas", "Todas"), ("prenhe", "Prenhes"), ("inseminada", "Inseminadas"), ("em_protocolo", "Em protocolo"), ("com_touro", "Com touro"),
           ("vazia", "Vazias"), ("duvidosa", "Duvidosas"), ("parida", "Paridas, não aptas"), ("apta", "Aptas"), ("novilha_leve", "Novilhas leves")]
DG_RESULTS = {"prenhe": "Prenhe", "vazia": "Vazia", "duvidosa": "Duvidosa"}
DG_SOURCES = {"iatf": "Da IATF", "touro": "Do touro", "nao_sei": "Não sei"}
DECISIONS = {"ressincronizar": "Ressincronizar", "touro": "Mandar para o touro", "descarte": "Descartar"}
EVENT_LABELS = {"inseminacao": "Inseminada", "diagnostico": "Diagnóstico", "decisao": "Decisão", "desmama": "Desmama"}


def is_semen(name: str | None) -> bool:
    return bool(re.search(r"s[eê]men", name or "", re.I))


def _plural(n: int, one: str, many: str) -> str:
    return f"{herd.fmt_int(n)} {one if n == 1 else many}"


def _steps(p: LivestockProtocol) -> list[dict]:
    try:
        raw = json.loads(p.steps or "[]")
    except ValueError:
        raw = []
    done = {int(x) for x in (p.done or "").split(",") if x.strip().isdigit()}
    out = []
    for i, s in enumerate(raw):
        due = p.d0 + timedelta(days=int(s.get("day", 0)))
        out.append({"i": i, "day": int(s.get("day", 0)), "label": s.get("label", ""), "action": s.get("action", "protocolo"), "due": due, "done": i in done})
    return out


def _model_steps(model: str, d0: date, end: date | None) -> list[dict]:
    if model == "touro":
        days = max(((end or d0 + timedelta(days=90)) - d0).days, 1)
        return [{"day": 0, "label": "Touro entra no lote", "action": "protocolo"}, {"day": days, "label": "Tirar o touro do lote", "action": "protocolo"},
                {"day": days + BULL_DG_AFTER, "label": "Diagnóstico de prenhez", "action": "diagnostico"}]
    return [{"day": d, "label": label, "action": action} for d, label, action in MODELS[model]["steps"]]


# ---------------------------------------------------------------- leituras


def _females(animals, today: date) -> list[LivestockAnimal]:
    return [a for a in animals if a.sex == "F" and herd.category(a, today) in ("vaca", "novilha")]


def _events(db: Session, farm: Farm) -> dict[int, list[LivestockBreedingEvent]]:
    out: dict[int, list] = defaultdict(list)
    for e in db.query(LivestockBreedingEvent).filter(LivestockBreedingEvent.farm_id == farm.id).order_by(
            LivestockBreedingEvent.event_date, LivestockBreedingEvent.id).all():
        out[e.animal_id].append(e)
    return out


def _calvings(db: Session, farm: Farm) -> dict[int, list[LivestockAnimal]]:
    out: dict[int, list] = defaultdict(list)
    for calf in db.query(LivestockAnimal).filter(LivestockAnimal.organization_id == farm.organization_id, LivestockAnimal.mother_id.isnot(None),
                                                 LivestockAnimal.birth_date.isnot(None)).all():
        out[calf.mother_id].append(calf)
    for v in out.values():
        v.sort(key=lambda c: c.birth_date)
    return out


def _protocols(db: Session, farm: Farm, *, active_only: bool = False) -> list[LivestockProtocol]:
    q = db.query(LivestockProtocol).filter(LivestockProtocol.farm_id == farm.id)
    if active_only:
        q = q.filter(LivestockProtocol.status == "ativo")
    return q.order_by(LivestockProtocol.d0.desc(), LivestockProtocol.id.desc()).all()


def _members(db: Session, protocol_ids) -> dict[int, list[int]]:
    out: dict[int, list] = defaultdict(list)
    ids = list(protocol_ids)
    if ids:
        for pid, aid in db.execute(livestock_protocol_animals.select().where(livestock_protocol_animals.c.protocol_id.in_(ids))).all():
            out[pid].append(aid)
    return out


def season_for(db: Session, farm: Farm, today: date) -> LivestockBreedingSeason | None:
    rows = db.query(LivestockBreedingSeason).filter(LivestockBreedingSeason.farm_id == farm.id).order_by(LivestockBreedingSeason.starts_on.desc()).all()
    current = next((s for s in rows if s.starts_on <= today <= s.ends_on), None)
    return current or next((s for s in rows if s.starts_on <= today), None) or (rows[-1] if rows else None)


def _expected(e: LivestockBreedingEvent | None) -> date | None:
    return e.expected_calving if e else None


def female_status(a: LivestockAnimal, evs: list, calves: list, prot: LivestockProtocol | None, today: date, kg: float | None) -> dict:
    """Situação reprodutiva da fêmea e o próximo passo."""
    last_calv = calves[-1].birth_date if calves else None
    cycle = [e for e in evs if not last_calv or e.event_date > last_calv]
    ia = next((e for e in reversed(cycle) if e.kind == "inseminacao"), None)
    dg = next((e for e in reversed(cycle) if e.kind == "diagnostico"), None)
    dec = next((e for e in reversed(cycle) if e.kind == "decisao"), None)
    latest = max([x for x in [(ia.event_date, 2, "ia") if ia else None, (dg.event_date, 3, "dg") if dg else None,
                              (prot.d0, 1, "prot") if prot else None] if x], default=None)
    out = {"key": "", "sub": "", "next": "", "next_tone": "", "expected": None, "ia": ia, "dg": dg, "last_calving": last_calv}
    if latest and latest[2] == "dg":
        if dg.result == "prenhe":
            out["key"] = "prenhe"
            exp = dg.expected_calving
            out["expected"] = exp
            gest = (today - (exp - timedelta(days=GESTATION_DAYS))).days if exp else None
            out["sub"] = (f"{gest} dias · " if gest is not None and gest >= 0 else "") + ("IATF" if dg.source == "iatf" else ("touro" if dg.source == "touro" else "diagnóstico " + herd.fmt_day(dg.event_date, False)))
            out["next"] = (f"parto ~{herd.fmt_day(exp)}" if exp and exp >= today else (f"parto previsto passou ({herd.fmt_day(exp, False)})" if exp else "parto sem data prevista"))
            if exp and exp < today:
                out["next_tone"] = "warn"
        elif dg.result == "duvidosa":
            out["key"] = "duvidosa"
            out["sub"] = f"diagnóstico {herd.fmt_day(dg.event_date, False)}"
            out["next"] = f"repetir em {herd.fmt_day(dg.event_date + timedelta(days=DUBIOUS_REPEAT), False)}"
        else:
            out["key"] = "vazia"
            empties = [e for e in evs if e.kind == "diagnostico"]
            twice = len(empties) >= 2 and empties[-1].result == "vazia" and empties[-2].result == "vazia" and not (
                last_calv and empties[-2].event_date < last_calv)
            out["sub"] = "vazia em 2 diagnósticos" if twice else f"diagnóstico {herd.fmt_day(dg.event_date, False)}"
            if dec and dec.event_date >= dg.event_date:
                out["next"] = DECISIONS.get(dec.result, "Decidido")
                out["next_tone"] = "err" if dec.result == "descarte" else ""
            else:
                out["next"] = "Sugestão: descarte" if twice else "Decidir"
                out["next_tone"] = "warn" if twice else "err"
    elif latest and latest[2] == "ia":
        out["key"] = "inseminada"
        out["sub"] = f"{herd.fmt_day(ia.event_date, False)}" + (f" · {ia.sire}" if ia.sire else "")
        out["next"] = f"diagnóstico {herd.fmt_day(ia.event_date + timedelta(days=DG_AFTER_IA), False)}"
        out["expected"] = ia.event_date + timedelta(days=GESTATION_DAYS)
    elif latest and latest[2] == "prot":
        out["key"] = "com_touro" if prot.kind == "touro" else "em_protocolo"
        steps = _steps(prot)
        nxt = next((s for s in steps if not s["done"]), None)
        out["sub"] = f"{prot.name}" + (f" · {prot.sire}" if prot.kind == "touro" and prot.sire else "")
        out["next"] = f"{nxt['label'].lower()} {herd.fmt_day(nxt['due'], False)}" if nxt else "protocolo terminado"
    elif last_calv and (today - last_calv).days < APT_AFTER_CALVING:
        out["key"] = "parida"
        out["sub"] = f"pariu há {(today - last_calv).days} dias"
        out["next"] = f"apta a partir de {herd.fmt_day(last_calv + timedelta(days=APT_AFTER_CALVING), False)}"
    elif herd.category(a, today) == "novilha" and kg is not None and kg < HEIFER_MIN_KG:
        out["key"] = "novilha_leve"
        out["sub"] = f"{herd.fmt_num(kg, 0)} kg"
        out["next"] = f"faltam {herd.fmt_num(HEIFER_MIN_KG - kg, 0)} kg"
    else:
        out["key"] = "apta"
        out["sub"] = "sem pesagem" if herd.category(a, today) == "novilha" and kg is None else ("novilha" if herd.category(a, today) == "novilha" else "vazia, sem cobertura")
        out["next"] = "pode entrar num protocolo"
        out["next_tone"] = "ok"
    out["label"], out["tone"] = STATUS[out["key"]]
    return out


def _context(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    females = _females(animals, today)
    evs = _events(db, farm)
    calves = _calvings(db, farm)
    protocols = _protocols(db, farm)
    members = _members(db, [p.id for p in protocols])
    active_by_animal: dict[int, LivestockProtocol] = {}
    for p in sorted((p for p in protocols if p.status == "ativo"), key=lambda p: p.d0):
        for aid in members.get(p.id, []):
            active_by_animal[aid] = p
    kg = herd.last_weights(db, farm.id, [a.id for a in females])
    status = {a.id: female_status(a, evs.get(a.id, []), calves.get(a.id, []), active_by_animal.get(a.id), today,
                                  kg[a.id][1] if a.id in kg else None) for a in females}
    return {"animals": animals, "females": females, "events": evs, "calves": calves, "protocols": protocols, "members": members,
            "active_by_animal": active_by_animal, "kg": kg, "status": status}


def status_map(db: Session, farm: Farm, today: date) -> dict[int, dict]:
    """Para o tronco: situação de cada fêmea em texto curto."""
    ctx = _context(db, farm, today)
    return {aid: {"key": s["key"], "text": f"{s['label']}" + (f" · {s['sub']}" if s["sub"] else ""),
                  "ia": s["ia"].event_date.isoformat() if s["ia"] else "", "sire": (s["ia"].sire or "") if s["ia"] else ""}
            for aid, s in ctx["status"].items()}


def _ecc_text(v) -> str:
    return herd.fmt_num(float(v), 1) if v is not None else ""


def animal_history(db: Session, farm: Farm, a: LivestockAnimal, today: date, ctx: dict | None = None) -> dict:
    """Histórico reprodutivo da fêmea: partos, inseminações, diagnósticos, decisões e desmamas dos filhos."""
    evs = ctx["events"].get(a.id, []) if ctx else _events(db, farm).get(a.id, [])
    calves = ctx["calves"].get(a.id, []) if ctx else _calvings(db, farm).get(a.id, [])
    weans = {}
    if calves:
        for e in db.query(LivestockBreedingEvent).filter(LivestockBreedingEvent.kind == "desmama",
                                                         LivestockBreedingEvent.animal_id.in_([c.id for c in calves])).all():
            weans[e.animal_id] = e
    items = []
    for e in evs:
        if e.kind == "inseminacao":
            items.append((e.event_date, "info", "syringe", "Inseminada" + (f" · {e.sire}" if e.sire else ""),
                          ("escore " + _ecc_text(e.ecc)) if e.ecc is not None else "inseminação artificial"))
        elif e.kind == "diagnostico":
            title = DG_RESULTS.get(e.result, "Diagnóstico") + (f" · {DG_SOURCES[e.source].lower()}" if e.result == "prenhe" and e.source in DG_SOURCES else "")
            sub = f"parto previsto {herd.fmt_day(e.expected_calving)}" if e.expected_calving else "diagnóstico de prenhez"
            items.append((e.event_date, "pink" if e.result == "prenhe" else ("err" if e.result == "vazia" else "warn"), "heart", title, sub))
        elif e.kind == "decisao":
            items.append((e.event_date, "mute", "list", DECISIONS.get(e.result, "Decisão"), e.notes or "depois do diagnóstico"))
    for c in calves:
        items.append((c.birth_date, "green", "baby", f"Pariu {('o ' + c.tag) if c.tag else 'um bezerro'} ({'macho' if c.sex == 'M' else 'fêmea'})",
                      f"pai: {c.father}" if c.father else "pai não informado"))
        w = weans.get(c.id)
        if w:
            items.append((w.event_date, "ok", "scale", f"Desmamou {('o ' + c.tag) if c.tag else 'o bezerro'}",
                          f"{herd.fmt_num(float(w.weight_kg), 0)} kg" if w.weight_kg else "sem peso"))
    items.sort(key=lambda x: x[0], reverse=True)
    births = [c.birth_date for c in calves]
    gaps = [(b - a_).days / 30.44 for a_, b in zip(births, births[1:])]
    first = herd.age_months(a.birth_date, births[0]) if births and a.birth_date else None
    wkg = [float(w.weight_kg) for w in weans.values() if w.weight_kg]
    return {
        "items": [{"date": herd.fmt_day(d, False) + f"/{str(d.year)[2:]}", "tone": t, "icon": i, "title": ti, "sub": s} for d, t, i, ti, s in items],
        "calvings": len(calves),
        "interval": f"{herd.fmt_num(sum(gaps) / len(gaps), 1)} meses" if gaps else "—",
        "first": f"{first} meses" if first is not None else "—",
        "wean": f"{herd.fmt_num(sum(wkg) / len(wkg), 0)} kg" if wkg else "—",
    }


# ---------------------------------------------------------------- painel da estação


def _when(due: date, today: date) -> dict:
    d = (due - today).days
    if d < 0:
        return {"when": "Atrasado", "when_sub": f"há {_plural(-d, 'dia', 'dias')}", "tone": "late"}
    if d == 0:
        return {"when": "Hoje", "when_sub": herd.fmt_day(due, False), "tone": "soon"}
    if d == 1:
        return {"when": "Amanhã", "when_sub": herd.fmt_day(due, False), "tone": "soon"}
    return {"when": herd.fmt_day(due, False), "when_sub": f"em {_plural(d, 'dia', 'dias')}", "tone": "soon" if d <= 7 else ""}


ACTION_ICON = {"protocolo": ("syringe", "warn"), "inseminar": ("heart", "green"), "diagnostico": ("heart", "pink"), "decidir": ("alert", "err"),
               "repetir": ("heart", "warn")}


def _lots_of(animals) -> list[int]:
    return sorted({a.lot_id or 0 for a in animals})


def protocol_view(p: LivestockProtocol, member_ids: list[int], by_id: dict, today: date, stock: dict) -> dict:
    steps = _steps(p)
    first = next((s for s in steps if not s["done"]), None)
    animals = [by_id[i] for i in member_ids if i in by_id]
    semen = stock.get(p.semen_input_id) if p.semen_input_id else None
    return {
        "id": p.id, "name": p.name, "kind": p.kind, "model": p.model, "model_label": MODELS.get(p.model, MODELS["3"])["label"],
        "d0": herd.fmt_day(p.d0), "status": p.status, "sire": p.sire or "", "heads": len(animals), "lots": _lots_of(animals),
        "animal_ids": [a.id for a in animals],
        "steps": [{"i": s["i"], "label": s["label"], "action": s["action"], "day": f"D{s['day']}", "date": herd.fmt_day(s["due"], False),
                   "iso": s["due"].isoformat(), "done": s["done"], "now": first is not None and s["i"] == first["i"]} for s in steps],
        "semen": {"name": semen["name"], "available": semen["available"], "text": semen["available_text"]} if semen else None,
        "done_text": f"{sum(1 for s in steps if s['done'])} de {len(steps)} passos",
    }


def overview(db: Session, farm: Farm, today: date) -> dict:
    ctx = _context(db, farm, today)
    by_id = {a.id: a for a in ctx["animals"]}
    lot_names = {lot.id: lot.name for lot in herd._lots(db, farm)}
    stock = {p["input_id"]: p for p in health.stock_products(db, farm, today)}
    status = ctx["status"]
    protos = [protocol_view(p, ctx["members"].get(p.id, []), by_id, today, stock) for p in ctx["protocols"]]
    todo: list[dict] = []
    horizon = today + timedelta(days=15)
    for pv, p in zip(protos, ctx["protocols"]):
        if p.status != "ativo":
            continue
        pending = [s for s in _steps(p) if not s["done"]]
        for k, s in enumerate(pending):
            if k > 0 and s["due"] > horizon:
                break
            icon, tone = ACTION_ICON[s["action"]]
            todo.append({"kind": "passo", "protocol_id": p.id, "step": s["i"], "title": p.name, "initials": "TR" if p.kind == "touro" else f"P{p.id % 100}",
                         "sub": f"{_plural(pv['heads'], 'fêmea', 'fêmeas')} · começou em {herd.fmt_day(p.d0, False)}",
                         "why": [{"label": s["label"], "icon": icon, "tone": tone}], "action": s["action"], "lots": pv["lots"],
                         "due": s["due"].isoformat(), "days": (s["due"] - today).days, "day": f"D{s['day']}", **_when(s["due"], today)})
    # inseminadas fora de protocolo ativo: diagnóstico a partir de 30 dias
    loose_ia: dict[int, list] = defaultdict(list)
    empties: list[LivestockAnimal] = []
    dubious: list[LivestockAnimal] = []
    for a in ctx["females"]:
        s = status[a.id]
        if s["key"] == "inseminada":
            p = ctx["active_by_animal"].get(a.id)
            if not (p and p.id == s["ia"].protocol_id):
                loose_ia[a.lot_id or 0].append(a)
        elif s["key"] == "vazia" and s["next"] in ("Decidir", "Sugestão: descarte"):
            empties.append(a)
        elif s["key"] == "duvidosa":
            dubious.append(a)
    for lot_id, group in loose_ia.items():
        due = min(status[a.id]["ia"].event_date for a in group) + timedelta(days=DG_AFTER_IA)
        name = lot_names.get(lot_id, "Sem lote")
        todo.append({"kind": "diagnostico", "title": f"Inseminadas · {name}", "initials": herd._initials(name), "sub": _plural(len(group), "fêmea", "fêmeas"),
                     "why": [{"label": "Diagnóstico de prenhez", "icon": "heart", "tone": "pink"}], "action": "diagnostico", "lots": [lot_id],
                     "animal_ids": [a.id for a in group], "due": due.isoformat(), "days": (due - today).days, **_when(due, today)})
    if empties:
        due = min(status[a.id]["dg"].event_date for a in empties) + timedelta(days=3)
        todo.append({"kind": "decidir", "title": "Vazias do diagnóstico", "initials": "VZ", "sub": _plural(len(empties), "fêmea", "fêmeas"),
                     "why": [{"label": "Decidir: ressincronizar, touro ou descarte", "icon": "alert", "tone": "err"}], "action": "decidir", "lots": _lots_of(empties),
                     "animal_ids": [a.id for a in empties], "due": due.isoformat(), "days": (due - today).days, **_when(due, today)})
    if dubious:
        due = min(status[a.id]["dg"].event_date for a in dubious) + timedelta(days=DUBIOUS_REPEAT)
        todo.append({"kind": "diagnostico", "title": "Diagnóstico duvidoso", "initials": "DV", "sub": _plural(len(dubious), "fêmea", "fêmeas"),
                     "why": [{"label": "Repetir o diagnóstico", "icon": "heart", "tone": "warn"}], "action": "diagnostico", "lots": _lots_of(dubious),
                     "animal_ids": [a.id for a in dubious], "due": due.isoformat(), "days": (due - today).days, **_when(due, today)})
    todo.sort(key=lambda t: t["due"])
    # matrizes
    rows = []
    for a in sorted(ctx["females"], key=lambda a: (a.tag or "").zfill(12)):
        s = status[a.id]
        rows.append({"id": a.id, "tag": herd.tag_label(a), "cat": herd.category_label(a, herd.category(a, today)), "age": herd.age_label(a, today),
                     "lot": lot_names.get(a.lot_id, "Sem lote"), "lot_id": a.lot_id or 0, "key": s["key"], "label": s["label"], "tone": s["tone"],
                     "sub": s["sub"], "next": s["next"], "next_tone": s["next_tone"],
                     "last_calving": herd.fmt_day(s["last_calving"]) if s["last_calving"] else ("pariu (sem data)" if a.has_calved else "—"),
                     "ecc": _ecc_text(next((e.ecc for e in reversed(ctx["events"].get(a.id, [])) if e.ecc is not None), None)),
                     "protocol_id": ctx["active_by_animal"][a.id].id if a.id in ctx["active_by_animal"] else None})
    counts = Counter(r["key"] for r in rows)
    # resumo da estação
    season = season_for(db, farm, today)
    start = season.starts_on if season else today - timedelta(days=365)
    end = (season.ends_on if season else today) + timedelta(days=120)
    in_win = lambda d: start <= d <= end  # noqa: E731
    exposed, pregnant, ia_first, ia_resync = set(), set(), set(), set()
    proto_model = {p.id: p.model for p in ctx["protocols"]}
    for p in ctx["protocols"]:
        if in_win(p.d0):
            exposed.update(ctx["members"].get(p.id, []))
    for aid, evs in ctx["events"].items():
        last_dg = None
        for e in evs:
            if not in_win(e.event_date):
                continue
            if e.kind in ("inseminacao", "diagnostico"):
                exposed.add(aid)
            if e.kind == "inseminacao":
                (ia_resync if proto_model.get(e.protocol_id) == "ressinc" else ia_first).add(aid)
            if e.kind == "diagnostico":
                last_dg = e
        if last_dg and last_dg.result == "prenhe":
            pregnant.add(aid)
    exposed &= set(status) | pregnant
    due_dg = [a for a in ctx["females"] if status[a.id]["key"] == "inseminada"]
    first_dg = min((status[a.id]["ia"].event_date + timedelta(days=DG_AFTER_IA) for a in due_dg), default=None)
    exp = [status[a.id]["expected"] for a in ctx["females"] if status[a.id]["key"] == "prenhe" and status[a.id]["expected"]]
    season_days = (season.ends_on - season.starts_on).days + 1 if season else None
    season_day = (min(today, season.ends_on) - season.starts_on).days + 1 if season and today >= season.starts_on else 0
    return {
        "season": {"id": season.id, "name": season.name, "starts": season.starts_on.isoformat(), "ends": season.ends_on.isoformat(),
                   "text": f"{season.name} · {herd.fmt_day(season.starts_on)} a {herd.fmt_day(season.ends_on)}",
                   "day": season_day, "days": season_days, "pct": round(min(season_day, season_days) / season_days * 100) if season_days else 0,
                   "running": season.starts_on <= today <= season.ends_on} if season else None,
        "summary": {
            "rate": f"{round(len(pregnant) / len(exposed) * 100)}%" if exposed else "—",
            "rate_sub": f"{_plural(len(pregnant), 'prenhe', 'prenhes')} de {_plural(len(exposed), 'exposta', 'expostas')}" if exposed else "nenhum diagnóstico ainda",
            "ia": len(ia_first | ia_resync), "ia_sub": f"{herd.fmt_int(len(ia_first))} na 1ª IATF · {herd.fmt_int(len(ia_resync))} na ressincronização",
            "dg": len(due_dg), "dg_sub": f"a partir de {herd.fmt_day(first_dg, False)}" if first_dg else "nenhuma inseminada esperando",
            "births": len(exp), "births_sub": f"de {herd.fmt_day(min(exp))} a {herd.fmt_day(max(exp))}" if exp else "sem prenhez com data",
        },
        "todo": todo, "matrizes": rows, "protocols": protos,
        "filters": [{"key": k, "label": label, "count": len(rows) if k == "todas" else counts.get(k, 0)} for k, label in FILTERS
                    if k == "todas" or counts.get(k)],
        "models": [{"key": k, "label": m["label"], "sub": m["sub"], "steps": [{"day": d, "label": lb} for d, lb, _ in m["steps"]]} for k, m in MODELS.items()],
        "semen": [{"input_id": p["input_id"], "name": p["name"], "available": p["available"], "text": p["available_text"], "unit": p["unit"],
                   "unit_cost": p["unit_cost"]} for p in stock.values() if is_semen(p["name"])],
        "bulls": [{"id": a.id, "tag": herd.tag_label(a)} for a in ctx["animals"] if a.sex == "M" and herd.category(a, today) == "touro"],
        "lot_names": {str(k): v for k, v in lot_names.items()},
    }


def history_map(db: Session, farm: Farm, today: date, ids) -> dict:
    ctx = _context(db, farm, today)
    by_id = {a.id: a for a in ctx["females"]}
    return {str(i): animal_history(db, farm, by_id[i], today, ctx) for i in ids if i in by_id}


# ---------------------------------------------------------------- ações


def save_season(db: Session, farm: Farm, payload: dict, today: date) -> dict:
    starts = herd.parse_day(payload.get("starts_on"), "o começo da estação")
    ends = herd.parse_day(payload.get("ends_on"), "o fim da estação")
    if ends <= starts:
        raise herd.HerdError("O fim da estação precisa ser depois do começo.")
    if (ends - starts).days > 300:
        raise herd.HerdError("A estação de monta vai até uns 10 meses. Confira as datas.")
    name = herd._clean(payload.get("name"), 80) or f"Estação {starts.year}/{str(ends.year)[2:]}"
    sid = herd._opt_id(payload.get("id"))
    s = db.get(LivestockBreedingSeason, sid) if sid else None
    if s is not None and s.farm_id != farm.id:
        s = None
    if s is None:
        s = LivestockBreedingSeason(organization_id=farm.organization_id, farm_id=farm.id, created_at=herd._now())
        db.add(s)
    else:
        s.version = (s.version or 1) + 1
    s.name, s.starts_on, s.ends_on, s.updated_at = name, starts, ends, herd._now()
    db.flush()
    return {"message": f"{name}: de {herd.fmt_day(starts)} a {herd.fmt_day(ends)}.", "id": s.id}


def protocol(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date, *, confirm: bool) -> dict:
    """Novo protocolo de IATF ou monta com touro, com prévia: quem entra, quem fica de fora e por quê, datas e sêmen."""
    model = payload.get("model") if payload.get("model") in MODELS else None
    if model is None:
        raise herd.HerdError("Escolha o modelo do protocolo.")
    d0 = herd.parse_day(payload.get("d0"), "a data do D0" if model != "touro" else "a data em que o touro entra")
    if d0 < today - timedelta(days=60):
        raise herd.HerdError("O D0 está muito no passado. Confira a data.")
    end = herd.parse_day(payload.get("end"), "a data de tirar o touro") if model == "touro" else None
    if end is not None and end <= d0:
        raise herd.HerdError("O touro sai depois de entrar: confira as datas.")
    ctx = _context(db, farm, today)
    by_id = {a.id: a for a in ctx["animals"]}
    ids = []
    for v in payload.get("animal_ids") or []:
        aid = herd._opt_id(v)
        if aid and aid not in ids:
            ids.append(aid)
    if not ids:
        raise herd.HerdError("Escolha as fêmeas que entram no protocolo.")
    ok, out, no_kg = [], defaultdict(list), []
    for aid in ids:
        a = by_id.get(aid)
        if a is None:
            raise herd.HerdError("Alguma fêmea não está mais no rebanho. Atualize a página.")
        s = ctx["status"].get(aid)
        if s is None:
            out["não é vaca nem novilha"].append(a)
        elif s["key"] in ("prenhe", "inseminada", "em_protocolo", "com_touro"):
            out[s["label"].lower()].append(a)
        elif s["key"] == "parida":
            out["parida há menos de 40 dias"].append(a)
        elif s["key"] == "novilha_leve":
            out[f"abaixo de {herd.fmt_num(HEIFER_MIN_KG, 0)} kg"].append(a)
        else:
            ok.append(a)
            if herd.category(a, today) == "novilha" and aid not in ctx["kg"]:
                no_kg.append(a)
    if not ok:
        raise herd.HerdError("Nenhuma das fêmeas escolhidas está apta agora. " + "; ".join(
            f"{_plural(len(v), 'está', 'estão')} {k}" for k, v in out.items()) + ".")
    steps = _model_steps(model, d0, end)
    semen = None
    sid = herd._opt_id(payload.get("semen_input_id"))
    if sid:
        semen = next((p for p in health.stock_products(db, farm, today) if p["input_id"] == sid), None)
        if semen is None:
            raise herd.HerdError("O sêmen escolhido não está no estoque. Atualize a página.")
    sire = herd._clean(payload.get("sire"), 80) or (semen["name"] if semen else None)
    if model == "touro" and not sire:
        raise herd.HerdError("Diga qual touro vai para o lote.")
    lines = [{"label": "Fêmeas no protocolo", "value": f"{len(ok)}"}]
    for s in steps:
        lines.append({"label": f"D{s['day']} · {s['label']}", "value": herd.fmt_day(d0 + timedelta(days=s["day"]))})
    if semen:
        lines.append({"label": f"Sêmen {semen['name']}", "value": f"precisa {len(ok)} doses · tem {semen['available_text']}"})
    warnings = [f"Ficam de fora {_plural(len(v), 'fêmea', 'fêmeas')} ({k}): {', '.join(herd.tag_label(a) for a in v[:6])}{'…' if len(v) > 6 else ''}."
                for k, v in out.items()]
    if no_kg:
        warnings.append(f"{_plural(len(no_kg), 'novilha está', 'novilhas estão')} sem pesagem: confira se já têm {herd.fmt_num(HEIFER_MIN_KG, 0)} kg.")
    if semen and semen["available"] + 1e-6 < len(ok):
        warnings.append(f"O estoque tem {semen['available_text']} de {semen['name']} para {len(ok)} fêmeas. Lance a compra em Insumos antes da inseminação.")
    if d0 < today:
        warnings.append("O D0 já passou: os passos com data antiga aparecem como atrasados (marque como feito se já fez).")
    if not confirm:
        return {"lines": lines, "warnings": warnings, "heads": len(ok)}
    lots = sorted({by_id[a.id].lot_id for a in ok if a.lot_id})
    lot_names = {lot.id: lot.name for lot in herd._lots(db, farm)}
    n = db.query(LivestockProtocol).filter(LivestockProtocol.farm_id == farm.id, LivestockProtocol.kind == ("touro" if model == "touro" else "iatf")).count() + 1
    default = (f"Touro {sire}" if model == "touro" else f"IATF {n}") + (f" · {' e '.join(lot_names[i] for i in lots[:2])}" if lots else "")
    season = season_for(db, farm, d0)
    p = LivestockProtocol(organization_id=farm.organization_id, farm_id=farm.id, season_id=season.id if season and season.starts_on <= d0 <= season.ends_on else None,
                          name=(herd._clean(payload.get("name"), 120) or default)[:120], kind="touro" if model == "touro" else "iatf", model=model, d0=d0,
                          steps=json.dumps(steps, ensure_ascii=False), done="", semen_input_id=semen["input_id"] if semen else None, sire=sire,
                          status="ativo", created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now())
    p.animals = ok
    db.add(p)
    db.flush()
    return {"message": f"{p.name} criado com {_plural(len(ok), 'fêmea', 'fêmeas')}. Os passos aparecem em Para fazer.", "protocol_id": p.id}


def _own_protocol(db: Session, farm: Farm, pid) -> LivestockProtocol:
    p = db.get(LivestockProtocol, herd._opt_id(pid) or 0)
    if p is None or p.farm_id != farm.id:
        raise herd.HerdError("Protocolo não encontrado. Atualize a página.")
    return p


def mark_step(db: Session, farm: Farm, protocol_id, step, done: bool = True) -> LivestockProtocol:
    p = _own_protocol(db, farm, protocol_id)
    steps = _steps(p)
    idx = herd._opt_id(step) if step not in (0, "0") else 0
    if idx is None or not 0 <= idx < len(steps):
        raise herd.HerdError("Passo não encontrado.")
    marked = {s["i"] for s in steps if s["done"]}
    (marked.add if done else marked.discard)(idx)
    p.done = ",".join(str(i) for i in sorted(marked))
    p.status = "encerrado" if len(marked) == len(steps) else "ativo"
    p.version = (p.version or 1) + 1
    p.updated_at = herd._now()
    db.flush()
    return p


def step_action(db: Session, farm: Farm, payload: dict) -> dict:
    if payload.get("close"):
        p = _own_protocol(db, farm, payload.get("protocol_id"))
        p.status = "encerrado"
        p.version = (p.version or 1) + 1
        p.updated_at = herd._now()
        return {"message": f"{p.name} encerrado."}
    p = mark_step(db, farm, payload.get("protocol_id"), payload.get("step"), payload.get("done", True) is not False)
    return {"message": "Passo marcado como feito." if payload.get("done", True) is not False else "Passo voltou para a lista."}


def decide(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date) -> dict:
    result = payload.get("result")
    if result not in DECISIONS:
        raise herd.HerdError("Escolha o que fazer com as vazias.")
    day = herd.parse_day(payload.get("date") or today)
    active = {a.id: a for a in herd._active(db, farm)}
    ids = [i for i in (herd._opt_id(v) for v in payload.get("animal_ids") or []) if i in active]
    if not ids:
        raise herd.HerdError("Escolha as fêmeas.")
    for aid in ids:
        db.add(LivestockBreedingEvent(organization_id=farm.organization_id, farm_id=farm.id, animal_id=aid, kind="decisao", event_date=day, result=result,
                                      notes=herd._clean(payload.get("notes"), 160), created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    db.flush()
    verb = {"ressincronizar": "vão para a ressincronização", "touro": "vão para o touro", "descarte": "ficam marcadas para descarte"}[result]
    return {"message": f"{_plural(len(ids), 'fêmea', 'fêmeas')} {verb}."}


# ---------------------------------------------------------------- curral (inseminar, diagnóstico, desmama)


def parse_rows(rows: list[dict], actions: list[str], active: dict, day: date) -> list[str]:
    """Confere os dados de reprodução de cada linha do tronco; devolve os avisos."""
    warns = []
    for r in rows:
        rep = r.get("repro") or {}
        a = r["animal"]
        if "inseminar" in actions and rep.get("ia"):
            if a.sex != "F":
                raise herd.HerdError(f"O {herd.tag_label(a)} é macho: tire a inseminação dele.")
        if "diagnostico" in actions and rep.get("dg"):
            if rep["dg"] not in DG_RESULTS:
                raise herd.HerdError(f"Escolha o resultado do diagnóstico do {herd.tag_label(a)}.")
            if a.sex != "F":
                raise herd.HerdError(f"O {herd.tag_label(a)} é macho: tire o diagnóstico dele.")
        ecc = rep.get("ecc")
        if ecc not in (None, ""):
            v = herd._num(ecc, "o escore corporal")
            if v is None or not 1 <= v <= 5:
                raise herd.HerdError(f"O escore corporal do {herd.tag_label(a)} vai de 1 a 5.")
    return warns


def corral_preview(db: Session, farm: Farm, p: dict, today: date) -> tuple[list[dict], list[str], dict]:
    """Linhas da conferência para inseminação, diagnóstico e desmama. Devolve (linhas, avisos, uso de sêmen por insumo)."""
    acts, rows, day = p["actions"], p["rows"], p["day"]
    lines, warnings, semen_use = [], [], Counter()
    if "inseminar" in acts:
        ia = [r for r in rows if (r.get("repro") or {}).get("ia")]
        if ia:
            sires = Counter(((r["repro"].get("sire") or "").strip() or "sem sêmen informado") for r in ia)
            lines.append({"label": "Inseminadas", "value": f"{len(ia)} · " + ", ".join(f"{k} ({v})" for k, v in sires.most_common(3))})
            lines.append({"label": "Diagnóstico de prenhez", "value": f"a partir de {herd.fmt_day(day + timedelta(days=DG_AFTER_IA))}"})
            for r in ia:
                sid = herd._opt_id(r["repro"].get("semen_input_id"))
                if sid:
                    semen_use[sid] += 1
        skipped = [herd.tag_label(r["animal"]) for r in rows if r["animal"].sex == "F" and not (r.get("repro") or {}).get("ia")]
        if skipped:
            warnings.append(f"Passaram sem inseminar: {', '.join(skipped[:8])}{'…' if len(skipped) > 8 else ''}.")
    if "diagnostico" in acts:
        res = Counter((r.get("repro") or {}).get("dg") for r in rows if (r.get("repro") or {}).get("dg"))
        n = sum(res.values())
        if n:
            lines.append({"label": "Diagnóstico de prenhez", "value": " · ".join(f"{res[k]} {DG_RESULTS[k].lower()}{'s' if res[k] != 1 else ''}" for k in DG_RESULTS if res[k])})
            lines.append({"label": "Taxa de prenhez neste diagnóstico", "value": f"{round(res['prenhe'] / n * 100)}%"})
            if res["vazia"]:
                warnings.append(f"{_plural(res['vazia'], 'vazia vai', 'vazias vão')} para a lista de decisão (ressincronizar, touro ou descarte).")
        miss = [herd.tag_label(r["animal"]) for r in rows if r["animal"].sex == "F" and not (r.get("repro") or {}).get("dg")]
        if miss:
            warnings.append(f"Passaram sem resultado de diagnóstico: {', '.join(miss[:8])}{'…' if len(miss) > 8 else ''}.")
    if "desmama" in acts:
        calves = [r for r in rows if herd.category(r["animal"], day) == "bezerro"]
        if calves:
            kgs = [r["kg"] for r in calves if r["kg"] is not None]
            lines.append({"label": "Desmamados", "value": f"{len(calves)}" + (f" · média {herd.fmt_num(sum(kgs) / len(kgs), 0)} kg" if kgs else "")})
            adj = [adjusted_205(r["animal"], r["kg"], day) for r in calves if r["kg"] is not None and r["animal"].birth_date]
            adj = [x for x in adj if x]
            if adj:
                lines.append({"label": "Peso ajustado aos 205 dias", "value": f"{herd.fmt_num(sum(adj) / len(adj), 0)} kg"})
        others = len(rows) - len(calves)
        if others:
            warnings.append(f"{_plural(others, 'animal não é bezerro', 'animais não são bezerros')}: passa{'m' if others != 1 else ''} sem desmama.")
    return lines, warnings, semen_use


def adjusted_205(a: LivestockAnimal, kg: float | None, day: date) -> float | None:
    if kg is None or not a.birth_date:
        return None
    age = (day - a.birth_date).days
    if age < 120 or age > 330:
        return None
    return round((kg - BIRTH_KG) / age * 205 + BIRTH_KG, 1)


def corral_save(db: Session, farm: Farm, p: dict, session: LivestockSession, user_id, today: date) -> None:
    acts, rows, day = p["actions"], p["rows"], p["day"]
    active_prot: dict[int, LivestockProtocol] = {}
    protos = _protocols(db, farm, active_only=True)
    members = _members(db, [x.id for x in protos])
    for x in sorted(protos, key=lambda x: x.d0):
        for aid in members.get(x.id, []):
            active_prot[aid] = x
    evs = _events(db, farm)
    now = herd._now()
    for r in rows:
        a, rep = r["animal"], (r.get("repro") or {})
        ecc = herd._num(rep.get("ecc"), "o escore") if rep.get("ecc") not in (None, "") else None
        prot = active_prot.get(a.id)
        base = dict(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, session_id=session.id, event_date=day, ecc=ecc,
                    created_by_user_id=user_id, created_at=now, updated_at=now)
        if "inseminar" in acts and rep.get("ia") and a.sex == "F":
            db.add(LivestockBreedingEvent(**base, kind="inseminacao", protocol_id=prot.id if prot else None,
                                          sire=herd._clean(rep.get("sire"), 80) or (prot.sire if prot else None),
                                          expected_calving=day + timedelta(days=GESTATION_DAYS), notes=r.get("note")))
        if "diagnostico" in acts and rep.get("dg") in DG_RESULTS and a.sex == "F":
            last_ia = next((e for e in reversed(evs.get(a.id, [])) if e.kind == "inseminacao" and e.event_date <= day), None)
            source = rep.get("source") if rep.get("source") in DG_SOURCES else ("iatf" if last_ia else "touro")
            expected, sire = None, None
            if rep["dg"] == "prenhe":
                if source == "iatf" and last_ia:
                    expected, sire = last_ia.event_date + timedelta(days=GESTATION_DAYS), last_ia.sire
                else:
                    gd = herd._num(rep.get("gest_days"), "os dias de prenhez") if rep.get("gest_days") not in (None, "") else None
                    if gd and 20 <= gd <= 280:
                        expected = day - timedelta(days=int(gd)) + timedelta(days=GESTATION_DAYS)
                    sire = prot.sire if prot and prot.kind == "touro" else None
            db.add(LivestockBreedingEvent(**base, kind="diagnostico", protocol_id=prot.id if prot else (last_ia.protocol_id if last_ia else None),
                                          result=rep["dg"], source=source if rep["dg"] == "prenhe" else None, sire=sire, expected_calving=expected,
                                          notes=r.get("note")))
        if "desmama" in acts and herd.category(a, day) == "bezerro":
            db.add(LivestockBreedingEvent(**base, kind="desmama", weight_kg=r["kg"], notes=r.get("note")))
    # protocolo: passo feito
    pid, step = herd._opt_id(p.get("protocol_id")), p.get("step")
    if pid and step not in (None, ""):
        x = db.get(LivestockProtocol, pid)
        if x is not None and x.farm_id == farm.id:
            mark_step(db, farm, pid, step, True)
    db.flush()


# ---------------------------------------------------------------- partos e desmama


def calving(db: Session, farm: Farm, today: date) -> dict:
    ctx = _context(db, farm, today)
    lot_names = {lot.id: lot.name for lot in herd._lots(db, farm)}
    pastures = {x.id: x.name for x in herd._pastures(db, farm, only_active=False)}
    status = ctx["status"]
    # partos previstos
    due = []
    for a in ctx["females"]:
        s = status[a.id]
        if s["key"] != "prenhe" or not s["expected"]:
            continue
        exp = s["expected"]
        d = (exp - today).days
        dg = s["dg"]
        why = []
        if d <= 30:
            why.append({"label": "Separar para parir" if d >= 0 else "Passou da data", "icon": "map" if d >= 0 else "alert", "tone": "warn" if d >= 0 else "err"})
        if not a.has_calved:
            why.append({"label": "Primeira cria: acompanhar", "icon": "heart", "tone": "info"})
        if not why:
            why.append({"label": "Prenhe", "icon": "heart", "tone": "pink"})
        due.append({"id": a.id, "tag": herd.tag_label(a), "cat": herd.category_label(a, herd.category(a, today)), "age": herd.age_label(a, today),
                    "lot": lot_names.get(a.lot_id, "Sem lote"), "pasture": pastures.get(a.pasture_id, "Sem pasto"),
                    "sire": (dg.sire if dg else "") or "", "source": DG_SOURCES.get(dg.source, "") if dg else "", "iso": exp.isoformat(),
                    "date": herd.fmt_day(exp, False), "full": herd.fmt_day(exp), "days": d, "why": why,
                    "since": herd.fmt_day(exp - timedelta(days=GESTATION_DAYS), False), "calvings": len(ctx["calves"].get(a.id, [])),
                    **_when(exp, today)})
    due.sort(key=lambda r: r["iso"])
    months = Counter(r["iso"][:7] for r in due if r["days"] >= -30)
    keys = sorted(months)
    bars = [{"label": herd.MONTHS[int(k[5:]) - 1][:3], "year": k[:4], "n": months[k], "now": k == today.isoformat()[:7]} for k in keys[:12]]
    top = max((b["n"] for b in bars), default=1) or 1
    for b in bars:
        b["pct"] = round(b["n"] / top * 100)
    # nascimentos (últimos 12 meses)
    since = today - timedelta(days=365)
    births = []
    by_id = {a.id: a for a in db.query(LivestockAnimal).filter(LivestockAnimal.organization_id == farm.organization_id).all()}
    for mother_id, calves in ctx["calves"].items():
        mother = by_id.get(mother_id)
        if mother is None or mother.farm_id != farm.id:
            continue
        for c in calves:
            if c.birth_date >= since:
                births.append({"id": c.id, "tag": herd.tag_label(c), "sex": "Macho" if c.sex == "M" else "Fêmea", "mother": herd.tag_label(mother),
                               "mother_id": mother.id, "father": c.father or "—", "date": herd.fmt_day(c.birth_date), "iso": c.birth_date.isoformat(),
                               "status": herd.STATUS_LABELS.get(c.status, c.status), "alive": c.status == "ativo"})
    births.sort(key=lambda r: r["iso"], reverse=True)
    # desmama
    weaned = {aid for (aid,) in db.query(LivestockBreedingEvent.animal_id).filter(LivestockBreedingEvent.farm_id == farm.id,
                                                                               LivestockBreedingEvent.kind == "desmama").all()}
    calves_now = [a for a in ctx["animals"] if herd.category(a, today) == "bezerro" and a.id not in weaned]
    kg = herd.last_weights(db, farm.id, [a.id for a in calves_now])
    ready = []
    for a in calves_now:
        months_old = herd.age_months(a.birth_date, today)
        if months_old is None or months_old < WEAN_MONTHS:
            continue
        w = kg.get(a.id)
        mother = by_id.get(a.mother_id) if a.mother_id else None
        adj = adjusted_205(a, w[1], w[0]) if w else None
        ready.append({"id": a.id, "tag": herd.tag_label(a), "sex": a.sex, "cat": f"{'Macho' if a.sex == 'M' else 'Fêmea'} · {herd.age_label(a, today)}",
                      "mother": herd.tag_label(mother) if mother else (a.mother_tag or "—"), "lot_id": a.lot_id or 0, "lot": lot_names.get(a.lot_id, "Sem lote"),
                      "kg": f"{herd.fmt_num(w[1], 0)} kg" if w else "—", "adj": f"{herd.fmt_num(adj, 0)} kg" if adj else "pesar no curral",
                      "b19": a.sex == "F" and 3 <= months_old <= 8})
    ready.sort(key=lambda r: r["tag"].zfill(12))
    soon = sum(1 for a in calves_now if (herd.age_months(a.birth_date, today) or 0) in (WEAN_MONTHS - 2, WEAN_MONTHS - 1))
    wean_ev = db.query(LivestockBreedingEvent).filter(LivestockBreedingEvent.farm_id == farm.id, LivestockBreedingEvent.kind == "desmama",
                                                      LivestockBreedingEvent.event_date >= since).all()
    wkg = [float(e.weight_kg) for e in wean_ev if e.weight_kg]
    adj = [adjusted_205(by_id[e.animal_id], float(e.weight_kg), e.event_date) for e in wean_ev if e.weight_kg and e.animal_id in by_id]
    adj = [x for x in adj if x]
    dead = sum(1 for b in births if b["status"] == "Morto")
    next60 = [r for r in due if 0 <= r["days"] <= 60]
    return {
        "summary": {
            "births": len(births), "births_sub": f"últimos 12 meses" + (f" · {_plural(dead, 'morte', 'mortes')}" if dead else ""),
            "next": len(next60), "next_sub": f"o primeiro em {next60[0]['date']}" if next60 else "nenhum parto previsto",
            "ready": len(ready), "ready_sub": f"com {WEAN_MONTHS} meses ou mais" + (f" · {soon} chegando" if soon else ""),
            "wean": f"{herd.fmt_num(sum(wkg) / len(wkg), 0)} kg" if wkg else "—",
            "wean_sub": f"ajustado aos 205 dias: {herd.fmt_num(sum(adj) / len(adj), 0)} kg" if adj else "nenhuma desmama pesada no ano",
        },
        "due": due, "bars": bars, "births": births, "ready": ready,
        "ready_lots": sorted({r["lot_id"] for r in ready}), "b19": sum(1 for r in ready if r["b19"]),
    }
