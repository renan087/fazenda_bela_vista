"""SiSFarm Pecuária — etapa 7: rastreabilidade e equipamentos.

O número oficial (PNIB: 15 dígitos, começa com 076) fica em ``LivestockAnimal.sisbov`` — quem veio de compra com SISBOV mantém
o número de origem. Cada colocação, perda, troca ou correção vira um ``LivestockTagEvent`` (nada é apagado). As faixas de
números recebidas do fornecedor (``LivestockTagRange``) dizem quanto sobra e o custo de cada brinco, que entra em Custos do gado
(Sanidade) do lote. Equipamentos (``LivestockDevice``): bastão leitor e balança; a leitura acontece no navegador.
Nesta etapa nada é enviado a sistemas do governo.
"""

from __future__ import annotations

import csv
import io
import re
from collections import Counter, defaultdict
from datetime import date

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockDevice, LivestockLot, LivestockPurchase, LivestockSale,
                                  LivestockSaleItem, LivestockTagEvent, LivestockTagRange, LivestockWeighing)
from app.services import livestock_herd as herd
from app.services import livestock_weights as weights
from app.services.livestock_herd import HerdError

DEVICES = {"brinco_botton": "Brinco + botton", "botton": "Botton", "brinco": "Brinco eletrônico"}
EVENTS = {"colocado": "Número oficial colocado", "perdido": "Brinco eletrônico perdido", "trocado": "Brinco trocado", "corrigido": "Número corrigido"}
DEVICE_KINDS = {"bastao": "Bastão leitor", "balanca": "Balança", "arquivo": "Arquivo da balança"}
LINKS = {"teclado": "Modo teclado", "bluetooth": "Bluetooth", "usb": "Cabo USB", "manual": "Digitar o peso", "arquivo": "Por arquivo"}
MAX_RANGE = 20000


def digits(raw) -> str:
    return re.sub(r"\D", "", str(raw or ""))


def parse_number(raw, label: str = "o número oficial") -> str:
    d = digits(raw)
    if len(d) != 15 or not d.startswith("076"):
        raise HerdError(f"Confira {label}: tem 15 dígitos e começa com 076 (ex.: 076 0000 1234 5601).")
    return d


def fmt(num: str | None) -> str:
    d = digits(num)
    if len(d) == 15:
        return f"{d[:3]} {d[3:7]} {d[7:11]} {d[11:]}"
    return num or ""


def short(num: str | None) -> str:
    d = digits(num)
    return f"…{d[-4:]}" if len(d) >= 4 else (num or "")


def _plural(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _ranges(db: Session, farm: Farm) -> list[LivestockTagRange]:
    return db.query(LivestockTagRange).filter(LivestockTagRange.farm_id == farm.id).order_by(LivestockTagRange.received_on.desc(), LivestockTagRange.id.desc()).all()


def range_of(ranges, num: str) -> LivestockTagRange | None:
    n = int(num)
    return next((r for r in ranges if int(r.first_number) <= n <= int(r.last_number)), None)


def _events(db: Session, farm: Farm) -> list[LivestockTagEvent]:
    return db.query(LivestockTagEvent).filter(LivestockTagEvent.farm_id == farm.id).order_by(LivestockTagEvent.event_date, LivestockTagEvent.id).all()


def _used_numbers(db: Session, farm: Farm, events=None) -> set[str]:
    """Números que já saíram de uma faixa: colocados (mesmo que depois perdidos) e os que estão nos animais."""
    used = {digits(e.number) for e in (events if events is not None else _events(db, farm)) if e.number and e.kind in ("colocado", "trocado", "corrigido")}
    used |= {digits(a.sisbov) for a in db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.sisbov.isnot(None))}
    return {u for u in used if u}


def _open_lost(events) -> dict[int, LivestockTagEvent]:
    last: dict[int, LivestockTagEvent] = {}
    for e in events:
        last[e.animal_id] = e
    return {aid: e for aid, e in last.items() if e.kind == "perdido"}


def _range_row(r: LivestockTagRange, used: set[str], lost: Counter) -> dict:
    a, b = int(r.first_number), int(r.last_number)
    count = b - a + 1
    n_used = sum(1 for u in used if len(u) == 15 and a <= int(u) <= b)
    return {"id": r.id, "first": fmt(r.first_number), "last": fmt(r.last_number), "first_short": short(r.first_number), "last_short": short(r.last_number),
            "count": count, "used": n_used, "left": count - n_used, "lost": lost.get(r.id, 0), "device": DEVICES.get(r.device, r.device),
            "device_key": r.device, "supplier": r.supplier or "", "invoice": r.invoice or "", "received": herd.fmt_day(r.received_on),
            "received_iso": r.received_on.isoformat(), "unit_cost": float(r.unit_cost) if r.unit_cost is not None else None,
            "unit_cost_text": f"R$ {herd.fmt_num(float(r.unit_cost), 2)}/un" if r.unit_cost is not None else "—"}


def _origin(a: LivestockAnimal, mothers: dict, purchases: dict) -> tuple[str, str]:
    if a.origin == "comprado":
        p = purchases.get(a.purchase_id)
        if p:
            return f"Compra {herd.fmt_day(p.arrival_date)}", f"GTA {p.gta_number}" if p.gta_number else p.seller_name
        return "Compra", ""
    if a.origin == "nascido":
        m = mothers.get(a.mother_id)
        return ("Nascida aqui" if a.sex == "F" else "Nascido aqui"), (f"mãe {herd.tag_label(m)}" if m else (f"mãe {a.mother_tag}" if a.mother_tag else ""))
    return "Já estava aqui", ""


def overview(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    lots = {l.id: l for l in herd._lots(db, farm)}
    ranges = _ranges(db, farm)
    events = _events(db, farm)
    used = _used_numbers(db, farm, events)
    lost_open = _open_lost(events)
    lost_by_range = Counter(e.range_id for e in events if e.kind == "perdido" and e.range_id)
    by_num = defaultdict(list)
    for a in animals:
        d = digits(a.sisbov)
        if len(d) >= 8:
            by_num[d].append(a)
    dupes = {n: v for n, v in by_num.items() if len(v) > 1}
    dupe_ids = {a.id for v in dupes.values() for a in v}
    has = [a for a in animals if a.sisbov]
    without = [a for a in animals if not a.sisbov]
    lot_rows = {r["id"]: r for r in weights.lot_rows(db, farm, today) if r.get("id")}
    rng_rows = [_range_row(r, used, lost_by_range) for r in ranges]
    stock = sum(r["left"] for r in rng_rows)
    mothers = {m.id: m for m in db.query(LivestockAnimal).filter(LivestockAnimal.id.in_({a.mother_id for a in animals if a.mother_id} or {0}))}
    purchases = {p.id: p for p in db.query(LivestockPurchase).filter(LivestockPurchase.farm_id == farm.id)}

    # para identificar
    todo = []
    no_num_by_lot = defaultdict(list)
    calves = []
    for a in without:
        if herd.category(a, today) == "bezerro":
            calves.append(a)
        else:
            no_num_by_lot[a.lot_id].append(a)
    for lot_id, items in no_num_by_lot.items():
        lot = lots.get(lot_id)
        row = lot_rows.get(lot_id) or {}
        leaving = bool(lot and lot.target_weight_kg)
        name = lot.name if lot else "Sem lote"
        days = row.get("forecast_days")
        sub = " · ".join(x for x in ((lot.pasture.name if lot and lot.pasture else ""), (f"meta de abate {herd.fmt_num(float(lot.target_weight_kg), 0)} kg" if leaving else ""),
                                     (f"faltam uns {days} dias" if leaving and days else "")) if x) or "sem lote"
        why = ([{"tone": "t-warn", "icon": "truck", "text": "Vão sair da fazenda"}] if leaving else []) + \
              [{"tone": "t-ok" if stock >= len(items) else "t-warn", "icon": "box", "text": f"{stock} brincos no estoque" if ranges else "Registre os brincos recebidos"}]
        todo.append({"kind": "lote", "rank": 0 if leaving else 3, "lot_id": lot_id, "av": _av(name), "title": f"{name} · {_plural(len(items), 'animal', 'animais')} sem número oficial",
                     "sub": sub, "why": why, "when": "Antes de sair" if leaving else "Quando puder", "when_sub": f"em uns {days} dias" if leaving and days else "no próximo curral",
                     "tone": "late" if leaving else "", "ids": [a.id for a in items]})
    if calves:
        todo.append({"kind": "bezerros", "rank": 1, "lot_id": None, "av": "BZ", "title": f"Bezerros · {_plural(len(calves), 'sem número oficial', 'sem número oficial')}",
                     "sub": f"{_plural(len(calves), 'bezerro', 'bezerros')} com a mãe na ficha", "why": [{"tone": "t-info", "icon": "baby", "text": "Brincar até a desmama"},
                                                                                                         {"tone": "t-mute", "icon": "tag", "text": "Origem: nascido aqui"}],
                     "when": "Na desmama", "when_sub": "ou no próximo curral", "tone": "soon", "ids": [a.id for a in calves]})
    if lost_open:
        tags = [herd.tag_label(db.get(LivestockAnimal, aid)) for aid in lost_open]
        todo.append({"kind": "perdido", "rank": 2, "lot_id": None, "av": "BP", "title": f"{', '.join(tags[:3])}{'…' if len(tags) > 3 else ''} · brinco eletrônico perdido",
                     "sub": f"{_plural(len(lost_open), 'animal esperando', 'animais esperando')} um brinco novo", "why": [{"tone": "t-err", "icon": "alert", "text": "Pôr um novo e ligar à ficha"},
                                                                                                                          {"tone": "t-mute", "icon": "link", "text": "O número antigo fica no histórico"}],
                     "when": "Próximo curral", "when_sub": f"desde {herd.fmt_day(min(e.event_date for e in lost_open.values()), False)}", "tone": "soon",
                     "ids": list(lost_open)})
    for n, items in dupes.items():
        todo.append({"kind": "repetido", "rank": 2, "lot_id": None, "av": "!!", "title": f"Número repetido · {short(n)}",
                     "sub": "Aparece " + " e ".join(f"na {herd.tag_label(a)} ({lots[a.lot_id].name if a.lot_id in lots else 'sem lote'})" for a in items[:3]),
                     "why": [{"tone": "t-err", "icon": "alert", "text": "Um dos dois foi digitado errado"}, {"tone": "t-mute", "icon": "signal", "text": "Ler com o bastão no tronco"}],
                     "when": "Conferir", "when_sub": "e corrigir", "tone": "late", "ids": [a.id for a in items]})
    todo.sort(key=lambda t: t["rank"])

    lot_need = Counter(a.lot_id for a in without)
    rows = []
    for a in sorted(animals, key=lambda a: (0 if a.id in dupe_ids or a.id in lost_open else 1 if not a.sisbov else 2, a.tag or "")):
        o1, o2 = _origin(a, mothers, purchases)
        d = digits(a.sisbov)
        if a.id in dupe_ids:
            sit, tone = "repetido", "bad"
        elif a.id in lost_open:
            sit, tone = "pôr outro", "bad"
        elif a.sisbov:
            sit, tone = "ok", "ok"
        elif herd.category(a, today) == "bezerro":
            sit, tone = "na desmama", "no"
        else:
            sit, tone = "sem número", "no"
        dev = "brinco perdido" if a.id in lost_open else (DEVICES.get(a.id_device, "eletrônico") if a.sisbov else ("só visual" if a.tag else "sem brinco"))
        rows.append({"id": a.id, "tag": herd.tag_label(a), "cat": f"{herd.category_label(a, herd.category(a, today))} · {a.breed or 'sem raça'} · {herd.age_label(a, today)}",
                     "number": fmt(a.sisbov) if len(d) == 15 else (a.sisbov or ""), "official": len(d) == 15, "device": dev,
                     "device_tone": "bad" if a.id in lost_open else ("ok" if a.sisbov else "mu"), "origin": o1, "origin_sub": o2, "sit": sit, "tone": tone,
                     "lot_id": a.lot_id, "lot": lots[a.lot_id].name if a.lot_id in lots else "Sem lote", "q": f"{a.tag or ''} {d}".lower()})
    lost_rows = []
    animals_by_id = {a.id: a for a in db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id)}
    for e in reversed([e for e in events if e.kind in ("perdido", "trocado", "corrigido")][-12:]):
        a = animals_by_id.get(e.animal_id)
        tag = herd.tag_label(a) if a else "Animal"
        if e.kind == "perdido":
            title, sub, st = f"{tag} · {short(e.number)} perdido", (e.notes or "esperando o novo") if e.animal_id in lost_open else "já ganhou outro", "aberto" if e.animal_id in lost_open else "ok"
        else:
            title, sub, st = f"{tag} · {short(e.old_number)} trocado por {short(e.number)}", "o número antigo ficou no histórico", "ok"
        lost_rows.append({"day": herd.fmt_day(e.event_date, False), "title": title, "sub": sub, "status": st})
    for r in rng_rows:
        r["needs"] = [{"name": lots[lid].name if lid in lots else "Sem lote", "n": n} for lid, n in lot_need.most_common(4)]
    total = len(animals)
    leaving = next((t for t in todo if t["kind"] == "lote" and t["rank"] == 0), None)
    summary = {
        "with": len(has), "total": total, "with_sub": f"{round(len(has) / total * 100) if total else 0}% do rebanho · brinco eletrônico ou botton",
        "without": len(without), "without_sub": (leaving["title"].split(" · ")[0] + f" ({len(leaving['ids'])}) vai sair da fazenda") if leaving else ("todos identificados" if not without else f"{len(calves)} bezerros até a desmama" if calves else "sem pressa: ninguém de saída"),
        "check": len(dupes) + len(lost_open), "check_sub": " · ".join(x for x in ((_plural(len(dupes), "número repetido", "números repetidos") if dupes else ""),
                                                                                  (_plural(len(lost_open), "brinco perdido", "brincos perdidos") if lost_open else ""))) or "nada para conferir",
        "stock": stock, "stock_sub": (f"faixa {rng_rows[0]['first_short']} a {rng_rows[0]['last_short']} · recebida em {herd.fmt_day(ranges[0].received_on, False)}" if ranges else "registre os brincos recebidos"),
    }
    lot_opts = []
    leaving_ids = {t["lot_id"] for t in todo if t["kind"] == "lote" and t["rank"] == 0}
    for lid, n in sorted(lot_need.items(), key=lambda kv: (kv[0] not in leaving_ids, -kv[1])):
        lot_opts.append({"id": lid or 0, "name": lots[lid].name if lid in lots else "Sem lote", "n": n,
                         "ids": [a.id for a in without if a.lot_id == lid]})
    return {"summary": summary, "todo": todo, "animals": rows, "ranges": rng_rows, "lost": lost_rows, "lot_needs": lot_opts,
            "devices": DEVICES, "has_ranges": bool(ranges)}


def _av(text: str) -> str:
    parts = [w for w in text.replace("·", " ").split() if w[:1].isalnum()]
    return ((parts[0][:1] + (parts[1][:1] if len(parts) > 1 else parts[0][1:2])) if parts else "AN").upper()


# ---------------------------------------------------------------- ficha de rastreabilidade
def timeline(db: Session, farm: Farm, animal_id, today: date) -> dict:
    a = herd._get(db, LivestockAnimal, farm, animal_id, "Animal não encontrado.")
    ev = []
    mother = db.get(LivestockAnimal, a.mother_id) if a.mother_id else None
    if a.origin == "nascido" and a.birth_date:
        ev.append((a.birth_date, 0, "t-green", "baby", f"Nasceu na {farm.name}",
                   " · ".join(x for x in ((f"mãe {herd.tag_label(mother)}" if mother else (f"mãe {a.mother_tag}" if a.mother_tag else "")), (f"pai: {a.father}" if a.father else "")) if x)))
    if a.purchase_id:
        p = db.get(LivestockPurchase, a.purchase_id)
        if p:
            ev.append((p.arrival_date, 0, "t-brown", "truck", f"Comprado de {p.seller_name}", f"GTA {p.gta_number}" if p.gta_number else "sem GTA registrada"))
    for e in db.query(LivestockTagEvent).filter(LivestockTagEvent.animal_id == a.id):
        sub = {"colocado": f"número oficial {short(e.number)} · {DEVICES.get(e.device, 'eletrônico').lower()}", "perdido": f"{short(e.number)} perdido" + (f" · {e.notes}" if e.notes else ""),
               "trocado": f"{short(e.old_number)} → {short(e.number)}", "corrigido": f"{short(e.old_number)} → {short(e.number)}"}[e.kind]
        ev.append((e.event_date, 1, "t-err" if e.kind == "perdido" else "t-ok", "shield", EVENTS[e.kind], sub))
    for w in db.query(LivestockWeighing).filter(LivestockWeighing.animal_id == a.id):
        ev.append((w.weigh_date, 3, "t-info", "scale", f"Pesagem · {weights.kg_text(float(w.weight_kg))}", "no curral" if w.source == "curral" else "pesagem"))
    for ap in db.query(LivestockApplication).filter(LivestockApplication.animal_id == a.id):
        ev.append((ap.applied_date, 2, "t-info", "syringe", ap.product_name, f"carência até {herd.fmt_day(ap.withdrawal_until)}" if ap.withdrawal_until else "sem carência"))
    for m in herd.movement_rows(db, farm, 80, animal_id=a.id):
        if m["kind"] in ("nascimento", "compra"):
            continue
        d = herd.parse_day(m["date_full"]) if m.get("date_full", "—") != "—" else None
        if d:
            ev.append((d, 2, "t-mute", "move", m["label"], m["detail"]))
    for it in db.query(LivestockSaleItem).filter(LivestockSaleItem.animal_id == a.id):
        s = db.get(LivestockSale, it.sale_id)
        if s:
            ev.append((s.sale_date, 4, "t-brown", "truck", f"Vendido para {s.buyer_name}", f"GTA {s.gta_number}" if s.gta_number else ""))
    ev.sort(key=lambda x: (x[0], x[1]))
    carence = max((ap.withdrawal_until for ap in db.query(LivestockApplication).filter(LivestockApplication.animal_id == a.id) if ap.withdrawal_until), default=None)
    purchases = {a.purchase_id: db.get(LivestockPurchase, a.purchase_id)} if a.purchase_id else {}
    o1, o2 = _origin(a, {a.mother_id: mother} if mother else {}, purchases)
    farms = 1 + (1 if a.purchase_id else 0)
    return {"id": a.id, "tag": herd.tag_label(a), "title": f"{herd.tag_label(a)} · {herd.category_label(a, herd.category(a, today))} {a.breed or ''}".strip(),
            "number": fmt(a.sisbov) if a.sisbov else "sem número oficial", "lot": a.lot.name if a.lot else "Sem lote", "pasture": a.pasture.name if a.pasture else "",
            "origin": o1, "origin_sub": o2, "farms": farms, "carence": herd.fmt_day(carence) if carence and carence >= today else "livre",
            "carence_tone": "warn" if carence and carence >= today else "ok", "farm": farm.name, "birth": herd.fmt_day(a.birth_date) if a.birth_date else "não informado",
            "sex": "Fêmea" if a.sex == "F" else "Macho", "breed": a.breed or "", "today": herd.fmt_day(today),
            "events": [{"day": herd.fmt_day(d), "tone": t, "icon": i, "title": ti, "sub": su} for d, _o, t, i, ti, su in ev]}


# ---------------------------------------------------------------- colocar, perder, faixas
def assign(db: Session, farm: Farm, payload: dict, user_id, today: date, *, confirm: bool, session_id: int | None = None) -> dict:
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise HerdError("A data não pode ser depois de hoje.")
    device = payload.get("device") if payload.get("device") in DEVICES else "brinco_botton"
    raw = [r for r in (payload.get("rows") or []) if isinstance(r, dict) and (r.get("number") or "").strip()]
    if not raw:
        raise HerdError("Leia ou digite pelo menos um número oficial.")
    ranges = _ranges(db, farm)
    events = _events(db, farm)
    used = _used_numbers(db, farm, events)
    lost_open = _open_lost(events)
    active = {a.id: a for a in herd._active(db, farm)}
    owner = {digits(a.sisbov): a for a in active.values() if a.sisbov and a.id not in lost_open}
    seen: dict[str, str] = {}
    ok, warns, errors = [], [], []
    for r in raw:
        a = active.get(herd._opt_id(r.get("animal_id")))
        if a is None:
            errors.append("Algum animal da lista não está mais no rebanho. Atualize a página.")
            continue
        try:
            num = parse_number(r.get("number"), f"o número do {herd.tag_label(a)}")
        except HerdError as exc:
            errors.append(str(exc))
            continue
        if num in seen:
            errors.append(f"O número {short(num)} foi lido duas vezes ({seen[num]} e {herd.tag_label(a)}).")
            continue
        seen[num] = herd.tag_label(a)
        if digits(a.sisbov) == num:
            warns.append(f"{herd.tag_label(a)} já tem o {short(num)}: nada muda.")
            continue
        other = owner.get(num)
        if other and other.id != a.id:
            errors.append(f"O {short(num)} já está no {herd.tag_label(other)}. Leia de novo ou corrija o número dele.")
            continue
        rng = range_of(ranges, num) if ranges else None
        if ranges and rng is None:
            errors.append(f"O {short(num)} não é de nenhuma faixa recebida. Confira o número ou registre a faixa em Brincos.")
            continue
        if num in used and not other:
            errors.append(f"O {short(num)} já foi usado antes (perdido ou trocado) e não volta para o estoque.")
            continue
        if a.sisbov and a.id not in lost_open and not r.get("replace"):
            errors.append(f"{herd.tag_label(a)} já tem o número {short(a.sisbov)}. Para corrigir, marque Corrigir na ficha dele.")
            continue
        kind = "colocado" if not a.sisbov else ("trocado" if a.id in lost_open else "corrigido")
        ok.append((a, num, rng, kind))
    if errors:
        raise HerdError(errors[0])
    by_lot = Counter(a.lot_id for a, *_ in ok)
    lots = {l.id: l for l in herd._lots(db, farm)}
    lines = []
    for lid, n in by_lot.most_common(3):
        members = [a for a in active.values() if a.lot_id == lid]
        before = sum(1 for a in members if a.sisbov)
        new = sum(1 for a, _n, _r, k in ok if a.lot_id == lid and k == "colocado")
        lines.append({"icon": "shield", "tone": "ok", "label": f"{lots[lid].name if lid in lots else 'Sem lote'} com número oficial",
                      "sub": f"{_plural(n, 'lido agora', 'lidos agora')}", "before": str(before), "value": str(before + new), "unit": f"de {len(members)}"})
    if ranges:
        left = sum(_range_row(r, used, Counter())["left"] for r in ranges)
        lines.append({"icon": "box", "tone": "info", "label": "Brincos no estoque", "sub": f"faixa {short(ranges[0].first_number)} a {short(ranges[0].last_number)}",
                      "before": str(left), "value": str(left - len(ok))})
    cost = sum(float(r.unit_cost or 0) for _a, _n, r, _k in ok if r)
    lines.append({"icon": "cow", "tone": "mute", "label": "Ficha de cada animal", "sub": "número, data e quem colocou", "value": str(len(ok)), "unit": "fichas"})
    if cost:
        lines.append({"icon": "coin", "tone": "green", "label": "Custo dos brincos", "sub": "Custos do gado › Sanidade do lote", "value": f"+ R$ {herd.fmt_num(cost, 2)}"})
    if not confirm:
        return {"impact": lines, "warnings": warns, "count": len(ok)}
    for a, num, rng, kind in ok:
        db.add(LivestockTagEvent(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, kind=kind, number=num,
                                 old_number=digits(a.sisbov) or None, event_date=day, device=device, range_id=rng.id if rng else None, lot_id=a.lot_id,
                                 session_id=session_id, cost=float(rng.unit_cost) if rng and rng.unit_cost is not None else None,
                                 created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
        a.sisbov, a.id_device, a.id_date = num, device, day
        a.version = (a.version or 1) + 1
        a.updated_at = herd._now()
    return {"message": f"{_plural(len(ok), 'número oficial gravado', 'números oficiais gravados')}." + (f" {len(warns)} sem mudança." if warns else "")}


def lost(db: Session, farm: Farm, payload: dict, user_id, today: date) -> dict:
    a = herd._get(db, LivestockAnimal, farm, payload.get("animal_id"), "Animal não encontrado.")
    if not a.sisbov:
        raise HerdError(f"{herd.tag_label(a)} ainda não tem número oficial.")
    if _open_lost(db.query(LivestockTagEvent).filter(LivestockTagEvent.animal_id == a.id).order_by(LivestockTagEvent.event_date, LivestockTagEvent.id).all()):
        raise HerdError(f"O brinco do {herd.tag_label(a)} já está como perdido.")
    day = herd.parse_day(payload.get("date") or today)
    db.add(LivestockTagEvent(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, kind="perdido", number=digits(a.sisbov), event_date=day,
                             device=a.id_device, lot_id=a.lot_id, notes=herd._clean(payload.get("notes"), 200), created_by_user_id=user_id,
                             created_at=herd._now(), updated_at=herd._now()))
    return {"message": f"{herd.tag_label(a)}: brinco perdido anotado. Ele aparece em Para identificar até ganhar outro."}


def save_range(db: Session, farm: Farm, payload: dict, user_id, today: date) -> dict:
    first = parse_number(payload.get("first"), "o primeiro número da faixa")
    last = parse_number(payload.get("last"), "o último número da faixa")
    if int(last) < int(first):
        raise HerdError("O último número precisa ser maior que o primeiro.")
    if int(last) - int(first) + 1 > MAX_RANGE:
        raise HerdError(f"Faixa grande demais: no máximo {herd.fmt_int(MAX_RANGE)} brincos por registro.")
    for r in _ranges(db, farm):
        if int(first) <= int(r.last_number) and int(last) >= int(r.first_number):
            raise HerdError(f"Essa faixa encosta na que vai de {short(r.first_number)} a {short(r.last_number)}. Confira os números.")
    received = herd.parse_day(payload.get("received_on") or today, "a data do recebimento")
    cost = herd._num(payload.get("unit_cost"), "o custo de cada brinco")
    device = payload.get("device") if payload.get("device") in DEVICES else "brinco_botton"
    db.add(LivestockTagRange(organization_id=farm.organization_id, farm_id=farm.id, first_number=first, last_number=last, device=device,
                             supplier=herd._clean(payload.get("supplier"), 120), invoice=herd._clean(payload.get("invoice"), 40), received_on=received,
                             unit_cost=cost, created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    return {"message": f"Faixa de {herd.fmt_int(int(last) - int(first) + 1)} brincos registrada."}


def csv_text(db: Session, farm: Farm, today: date) -> str:
    data = overview(db, farm, today)
    out = io.StringIO()
    w = csv.writer(out, delimiter=";")
    w.writerow(["Brinco", "Número oficial", "Dispositivo", "Categoria", "Lote", "Origem", "Detalhe da origem", "Situação"])
    for r in data["animals"]:
        w.writerow([r["tag"], r["number"], r["device"], r["cat"], r["lot"], r["origin"], r["origin_sub"], r["sit"]])
    return out.getvalue()


# ---------------------------------------------------------------- equipamentos
def devices(db: Session, farm: Farm, today: date) -> dict:
    items = db.query(LivestockDevice).filter(LivestockDevice.farm_id == farm.id, LivestockDevice.is_active.is_(True)).order_by(LivestockDevice.kind, LivestockDevice.id).all()
    rows = []
    for d in items:
        used_today = d.last_used_at is not None and d.last_used_at.date() == today
        if d.link in ("bluetooth", "usb"):
            hint = f"{LINKS[d.link]} · Chrome ou Edge no computador{' ou no Android' if d.link == 'bluetooth' else ''}"
        elif d.link == "teclado":
            hint = "Modo teclado · funciona em qualquer navegador, até no iPhone"
        elif d.link == "arquivo":
            hint = "Exporte o arquivo da balança (CSV ou TXT) e envie em Pesagens"
        else:
            hint = "Peso digitado no tronco"
        rows.append({"id": d.id, "kind": d.kind, "kind_label": DEVICE_KINDS.get(d.kind, d.kind), "name": d.name, "link": d.link, "link_label": LINKS.get(d.link, d.link),
                     "hint": hint, "stable_secs": d.stable_secs, "after_read": d.after_read, "reads": d.reads,
                     "last": (f"hoje {d.last_used_at.strftime('%H:%M')}" if used_today else herd.fmt_day(d.last_used_at.date(), False)) if d.last_used_at else "nunca usado",
                     "last_value": d.last_value or "", "icon": {"bastao": "signal", "balanca": "scale", "arquivo": "upload"}.get(d.kind, "plug")})
    reads_today = sum(d.reads for d in items if d.last_used_at and d.last_used_at.date() == today)
    weighed = db.query(LivestockWeighing).filter(LivestockWeighing.farm_id == farm.id, LivestockWeighing.source == "curral").order_by(LivestockWeighing.weigh_date.desc(), LivestockWeighing.id.desc()).first()
    summary = {"count": len(items), "count_sub": ", ".join(d.name for d in items[:2]) if items else "nenhum cadastrado",
               "reads": reads_today, "reads_sub": "leituras do bastão hoje" if reads_today else "nenhuma leitura hoje",
               "weight": weights.kg_text(float(weighed.weight_kg)) if weighed else "—", "weight_sub": f"último peso do curral em {herd.fmt_day(weighed.weigh_date, False)}" if weighed else "nenhuma pesagem no curral",
               "scales": sum(1 for d in items if d.kind == "balanca"), "readers": sum(1 for d in items if d.kind == "bastao")}
    return {"summary": summary, "devices": rows, "kinds": DEVICE_KINDS, "links": LINKS}


def save_device(db: Session, farm: Farm, payload: dict, user_id) -> dict:
    kind = payload.get("kind") if payload.get("kind") in DEVICE_KINDS else None
    if not kind:
        raise HerdError("Escolha o tipo: bastão, balança ou arquivo.")
    allowed = {"bastao": ("teclado", "bluetooth", "usb"), "balanca": ("bluetooth", "usb", "manual"), "arquivo": ("arquivo",)}[kind]
    link = payload.get("link") if payload.get("link") in allowed else allowed[0]
    name = herd._clean(payload.get("name"), 80) or DEVICE_KINDS[kind]
    secs = int(herd._num(payload.get("stable_secs"), "os segundos") or 2)
    if not 1 <= secs <= 10:
        raise HerdError("O peso estável vai de 1 a 10 segundos.")
    after = payload.get("after_read") if payload.get("after_read") in ("peso", "proximo") else "peso"
    did = herd._opt_id(payload.get("id"))
    if did:
        d = herd._get(db, LivestockDevice, farm, did, "Equipamento não encontrado.")
        d.kind, d.link, d.name, d.stable_secs, d.after_read = kind, link, name, secs, after
        d.version = (d.version or 1) + 1
        d.updated_at = herd._now()
        return {"message": f"{name} atualizado."}
    db.add(LivestockDevice(organization_id=farm.organization_id, farm_id=farm.id, kind=kind, name=name, link=link, stable_secs=secs, after_read=after,
                           created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now()))
    return {"message": f"{name} salvo."}


def remove_device(db: Session, farm: Farm, payload: dict) -> dict:
    d = herd._get(db, LivestockDevice, farm, payload.get("id"), "Equipamento não encontrado.")
    d.is_active = False
    d.updated_at = herd._now()
    return {"message": f"{d.name} removido."}


def device_read(db: Session, farm: Farm, payload: dict) -> dict:
    """Anota uma leitura (teste ou curral) e devolve o animal do brinco lido, se houver."""
    d = herd._get(db, LivestockDevice, farm, payload.get("id"), "Equipamento não encontrado.") if payload.get("id") else None
    value = str(payload.get("value") or "").strip()[:40]
    out = {"ok_read": bool(value)}
    if d:
        d.reads = (d.reads or 0) + int(payload.get("count") or 1)
        d.last_used_at = herd._now()
        d.last_value = value or d.last_value
    num = digits(value)
    if len(num) >= 8:
        a = next((x for x in herd._active(db, farm) if digits(x.sisbov) == num), None)
        out["number"] = fmt(num)
        out["animal"] = (f"{herd.tag_label(a)} · {herd.category_label(a, herd.category(a, date.today()))} · {a.lot.name if a.lot else 'sem lote'}" if a
                         else "Brinco que não está no rebanho desta fazenda")
    return out


# ---------------------------------------------------------------- manejo no curral (ação Pôr brinco oficial)
def corral_rows(db: Session, farm: Farm, p: dict, today: date) -> tuple[list[dict], list[str], list[str]]:
    """Linhas do curral com número oficial lido no tronco: prévia (linhas, avisos, erros)."""
    rows = [{"animal_id": r["animal"].id, "number": r.get("eid")} for r in p["rows"] if r.get("eid")]
    if not rows:
        return [], [], []
    try:
        res = assign(db, farm, {"rows": rows, "date": p["day"].isoformat()}, None, today, confirm=False)
    except HerdError as exc:
        return [], [], [str(exc)]
    return [{"label": "Números oficiais", "value": f"{res['count']} {'animal' if res['count'] == 1 else 'animais'}"}], res["warnings"], []


def corral_save(db: Session, farm: Farm, p: dict, session_id: int, user_id, today: date) -> None:
    rows = [{"animal_id": r["animal"].id, "number": r.get("eid")} for r in p["rows"] if r.get("eid")]
    if rows:
        assign(db, farm, {"rows": rows, "date": p["day"].isoformat()}, user_id, today, confirm=True, session_id=session_id)
