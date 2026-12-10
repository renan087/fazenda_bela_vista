"""Pecuária (etapa 3): compra e venda de gado.

Venda: animais (quem está em carência não vai para o abate), comprador, preço por arroba de carcaça, kg vivo ou
cabeça, Funrural retido, GTA e nota; confirmar tira os animais do rebanho e cria a conta a receber. No abate, o
valor final fecha com o romaneio do frigorífico (carcaça de cada animal).
Compra: categorias e peso na chegada, preço, frete e comissão; os animais entram no rebanho, no lote e no pasto,
as parcelas vão para contas a pagar e a quarentena entra no calendário.
Tudo tem prévia (antes → depois) e só grava com ``confirm=True``.
"""

from __future__ import annotations

import json
import unicodedata
from collections import Counter
from datetime import date, timedelta

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models.coffee_buyer import CoffeeBuyer
from app.models.farm import Farm
from app.models.finance_account import FinanceAccount
from app.models.finance_transaction import FinanceTransaction
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockDocument, LivestockLot, LivestockPasture,
                                  LivestockPurchase, LivestockSale, LivestockSaleItem, LivestockWeighing)
from app.repositories.farm import FarmRepository
from app.services import livestock_health as health
from app.services import livestock_herd as herd
from app.services.livestock_herd import HerdError, fmt_day, fmt_int, fmt_num

ARROBA_CARCASS_KG = 15.0
ARROBA_LIVE_KG = 30.0
PURPOSES = {"abate": "Abate", "recria": "Recria ou engorda", "reproducao": "Reprodução"}
SALE_MODES = {"arroba": "Por arroba de carcaça", "kg": "Por kg vivo", "cabeca": "Por cabeça"}
BUY_MODES = {"kg": "Por kg vivo", "arroba": "Por arroba", "cabeca": "Por cabeça"}
# (chave, rótulo, sexo, categoria do rebanho)
BUY_CATS = (
    ("bezerro", "Bezerro (macho até 12 meses)", "M", "bezerro"),
    ("bezerra", "Bezerra (fêmea até 12 meses)", "F", "bezerro"),
    ("garrote", "Garrote (macho de 12 a 24 meses)", "M", "garrote"),
    ("novilha", "Novilha (fêmea que ainda não pariu)", "F", "novilha"),
    ("boi", "Boi (macho acima de 24 meses)", "M", "boi"),
    ("vaca", "Vaca (fêmea que já pariu)", "F", "vaca"),
    ("touro", "Touro (reprodutor)", "M", "touro"),
)
BUY_CAT = {k: (label, sex, cat) for k, label, sex, cat in BUY_CATS}
AGENCIES = {
    "AC": "IDAF", "AL": "ADEAL", "AM": "ADAF", "AP": "DIAGRO", "BA": "ADAB", "CE": "ADAGRI", "DF": "SEAGRI", "ES": "IDAF",
    "GO": "Agrodefesa", "MA": "AGED", "MG": "IMA", "MS": "IAGRO", "MT": "INDEA", "PA": "ADEPARÁ", "PB": "SEDAP", "PE": "ADAGRO",
    "PI": "ADAPI", "PR": "ADAPAR", "RJ": "Defesa Agropecuária", "RN": "IDIARN", "RO": "IDARON", "RR": "ADERR", "RS": "Secretaria da Agricultura",
    "SC": "CIDASC", "SE": "EMDAGRO", "SP": "Defesa Agropecuária", "TO": "ADAPEC",
}
QUARANTINE_DAYS = 21
DOC_KINDS = {"gta": "GTA", "nota": "Nota", "romaneio": "Romaneio"}
DOC_MAX_BYTES = 8 * 1024 * 1024

money = health.money


def _num(value, label: str) -> float | None:
    return herd._num(value, label)


def _pos(value, label: str, *, required: bool = True) -> float:
    n = _num(value, label)
    if n is None or n <= 0:
        if required:
            raise HerdError(f"Informe {label}.")
        return 0.0
    return n


def _f(v) -> float:
    return float(v or 0)


def farm_uf(farm: Farm) -> str | None:
    tail = (farm.location or "").strip().upper()[-2:]
    return tail if tail in AGENCIES else None


def agency(farm: Farm) -> str:
    uf = farm_uf(farm)
    return f"{AGENCIES[uf]} ({uf})" if uf else "órgão de defesa agropecuária do estado"


def _accounts(db: Session, farm: Farm) -> list[dict]:
    rows = (db.query(FinanceAccount).filter(FinanceAccount.farm_id == farm.id)
            .order_by(FinanceAccount.is_default.desc(), FinanceAccount.display_order, FinanceAccount.id).all())
    return [{"id": a.id, "name": a.account_name} for a in rows]


def _buyers(db: Session, farm: Farm) -> list[dict]:
    rows = (db.query(CoffeeBuyer).filter(CoffeeBuyer.organization_id == farm.organization_id, CoffeeBuyer.active.is_(True))
            .order_by(CoffeeBuyer.name).all())
    return [{"id": b.id, "name": b.name, "doc": b.document or "", "city": " · ".join(x for x in (b.city, b.state) if x)} for b in rows]


def _account(db: Session, farm: Farm, account_id) -> FinanceAccount | None:
    aid = herd._opt_id(account_id)
    if not aid:
        return None
    acc = db.query(FinanceAccount).filter(FinanceAccount.id == aid, FinanceAccount.farm_id == farm.id).first()
    if acc is None:
        raise HerdError("Conta do Financeiro não encontrada.")
    return acc


def _finance(db: Session, farm: Farm, *, kind: str, account: FinanceAccount, day: date, amount: float, category: str, what: str,
             who: str, doc: str | None, installments: list[tuple[date, float]] | None, tx: FinanceTransaction | None = None) -> FinanceTransaction:
    """Lança no Financeiro (receita ou despesa). Com parcelas, fica a prazo; sem parcelas, à vista na data."""
    from app.services.forms import _replace_installments

    if tx is None:
        tx = FinanceTransaction(farm_id=farm.id, operation_type=kind, created_at=app_now())
        db.add(tx)
    tx.finance_account_id = account.id
    tx.launch_date = day
    tx.amount = round(amount, 2)
    tx.category = category
    tx.product_service = what[:180]
    tx.counterparty_name = who[:180]
    tx.document_number = (doc or None) and doc[:120]
    tx.source = "Pecuária"
    tx.payment_condition = "a_prazo" if installments else "a_vista"
    tx.installment_count = len(installments) if installments else 1
    tx.installment_frequency = "mensal" if installments else None
    tx.first_installment_date = installments[0][0] if installments else None
    db.flush()
    rows = [{"installment_number": i + 1, "due_date": due, "amount": round(val, 2), "status": "pendente"}
            for i, (due, val) in enumerate(installments or [])]
    _replace_installments(FarmRepository(db), tx, rows, commit=False)
    return tx


def _split(total: float, n: int, first: date) -> list[tuple[date, float]]:
    from app.services.forms import _finance_add_months

    cents = int(round(total * 100))
    base, rest = divmod(cents, n)
    return [(_finance_add_months(first, i), (base + (1 if i < rest else 0)) / 100) for i in range(n)]


def _users(db: Session, ids) -> dict[int, str]:
    return herd._users(db, ids)


def _norm(text: str) -> str:
    raw = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(raw.replace("_", " ").split())


# ---------------------------------------------------------------- venda


def _ready_ids(db: Session, farm: Farm, animals, kg: dict, carence: dict) -> set[int]:
    lots = {lot.id: lot for lot in herd._lots(db, farm)}
    out = set()
    for a in animals:
        lot = lots.get(a.lot_id)
        target = _f(lot.target_weight_kg) if lot else 0
        if target and a.id in kg and kg[a.id][1] >= target and a.id not in carence:
            out.add(a.id)
    return out


def _avg_yield(db: Session, farm: Farm, exclude_id: int | None = None) -> float | None:
    q = db.query(func.sum(LivestockSaleItem.carcass_kg), func.sum(LivestockSaleItem.live_kg)).join(LivestockSale, LivestockSale.id == LivestockSaleItem.sale_id).filter(
        LivestockSale.farm_id == farm.id, LivestockSaleItem.carcass_kg.isnot(None), LivestockSaleItem.live_kg.isnot(None))
    if exclude_id:
        q = q.filter(LivestockSale.id != exclude_id)
    carcass, live = q.one()
    return round(_f(carcass) / _f(live) * 100, 1) if live else None


def sale_state(db: Session, farm: Farm, today: date) -> dict:
    animals = herd._active(db, farm)
    kg = herd.last_weights(db, farm.id)
    carence = health.carence_by_animal(db, farm, today)
    lots = {lot.id: lot for lot in herd._lots(db, farm)}
    rows = []
    for a in sorted(animals, key=lambda x: (x.tag or "~", x.id)):
        lot = lots.get(a.lot_id)
        w = kg.get(a.id)
        target = _f(lot.target_weight_kg) if lot else 0
        if a.id in carence:
            tone, txt = "warn", f"Carência até {fmt_day(carence[a.id][0], year=False)}"
        elif w and target:
            gap = target - w[1]
            tone, txt = ("ok", "Na meta") if gap <= 0 else ("mute", f"{fmt_num(gap, 0)} kg abaixo")
        else:
            tone, txt = "mute", ""
        rows.append({"id": a.id, "tag": a.tag or "", "tag_text": herd.tag_label(a), "lot_id": a.lot_id or 0, "lot": lot.name if lot else "Sem lote",
                     "cat": herd.category_label(a, herd.category(a, today)), "sex": a.sex, "kg": w[1] if w else None,
                     "carence": fmt_day(carence[a.id][0]) if a.id in carence else None, "tone": tone, "status": txt})
    lot_rows = [{"id": lot.id, "name": lot.name, "heads": sum(1 for a in animals if a.lot_id == lot.id)} for lot in lots.values()]
    return {"animals": rows, "lots": [x for x in lot_rows if x["heads"]], "buyers": _buyers(db, farm), "accounts": _accounts(db, farm),
            "agency": agency(farm), "uf": farm_uf(farm) or "", "avg_yield": _avg_yield(db, farm), "purposes": PURPOSES, "modes": SALE_MODES,
            "farm_name": farm.name, "farm_location": farm.location or ""}


def _sale_values(mode: str, price: float, heads: int, live: float, yield_pct: float | None, funrural_pct: float) -> dict:
    carcass = live * yield_pct / 100 if mode == "arroba" and yield_pct else None
    if mode == "arroba":
        gross = carcass / ARROBA_CARCASS_KG * price
    elif mode == "kg":
        gross = live * price
    else:
        gross = heads * price
    gross = round(gross, 2)
    funrural = round(gross * funrural_pct / 100, 2)
    return {"carcass": carcass, "arrobas": carcass / ARROBA_CARCASS_KG if carcass else None, "gross": gross,
            "funrural": funrural, "net": round(gross - funrural, 2)}


def _costs(db: Session, animals) -> float:
    ids = [a.id for a in animals]
    entry = sum(_f(a.entry_cost) for a in animals)
    if not ids:
        return entry
    apps = db.query(func.sum(LivestockApplication.cost)).filter(LivestockApplication.animal_id.in_(ids)).scalar()
    return round(entry + _f(apps), 2)


def sale_preview(db: Session, farm: Farm, payload: dict, today: date, *, confirm: bool = False, user_id: int | None = None) -> dict:
    ids = [i for i in (herd._opt_id(v) for v in (payload.get("animal_ids") or [])) if i]
    if not ids:
        raise HerdError("Escolha os animais da venda.")
    animals = (db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.id.in_(ids)).all())
    if len(animals) != len(set(ids)):
        raise HerdError("Algum animal escolhido não está mais no rebanho. Atualize a página.")
    day = herd.parse_day(payload.get("date") or today, "a data do embarque")
    if day > today:
        raise HerdError("Registre a venda no dia do embarque: a data não pode ser depois de hoje.")
    purpose = payload.get("purpose") if payload.get("purpose") in PURPOSES else "abate"
    mode = payload.get("price_mode") if payload.get("price_mode") in SALE_MODES else "arroba"
    carence = health.carence_by_animal(db, farm, today if day < today else day)
    blocked = [a for a in animals if a.id in carence and carence[a.id][0] > day]
    if purpose == "abate" and blocked:
        names = ", ".join(f"{herd.tag_label(a)} (até {fmt_day(carence[a.id][0])})" for a in blocked[:6])
        raise HerdError(f"Animal em carência não pode ir para o abate: {names}. Tire esses da venda.")
    buyer_id = herd._opt_id(payload.get("buyer_id"))
    buyer = db.query(CoffeeBuyer).filter(CoffeeBuyer.id == buyer_id, CoffeeBuyer.organization_id == farm.organization_id).first() if buyer_id else None
    buyer_name = buyer.name if buyer else herd._clean(payload.get("buyer_name"), 180)
    if not buyer_name:
        raise HerdError("Escolha ou escreva o comprador.")
    buyer_city = " · ".join(x for x in (buyer.city, buyer.state) if x) if buyer else herd._clean(payload.get("buyer_city"), 120)
    price = _pos(payload.get("price"), "o preço")
    yield_pct = _num(payload.get("yield_pct"), "o rendimento") if mode == "arroba" else None
    if mode == "arroba" and not (35 <= (yield_pct or 0) <= 70):
        raise HerdError("Informe o rendimento de carcaça esperado (entre 35% e 70%; o comum é 50% a 55%).")
    funrural_pct = _num(payload.get("funrural_pct"), "o Funrural") or 0.0
    if funrural_pct > 10:
        raise HerdError("Confira o Funrural: o comum é 1,5% (pessoa física).")
    kg = herd.last_weights(db, farm.id, [a.id for a in animals])
    total_kg = _num(payload.get("total_kg"), "o peso total")
    missing = [a for a in animals if a.id not in kg]
    if total_kg:
        live = total_kg
    else:
        if mode != "cabeca" and missing:
            raise HerdError(f"{len(missing)} {'animal está' if len(missing) == 1 else 'animais estão'} sem pesagem. Informe o peso total do embarque.")
        live = sum(kg[a.id][1] for a in animals if a.id in kg)
    v = _sale_values(mode, price, len(animals), live, yield_pct, funrural_pct)
    account = _account(db, farm, payload.get("account_id"))
    due_days = int(_num(payload.get("due_days"), "o prazo") or 0)
    due = day + timedelta(days=due_days)
    gta = herd._clean(payload.get("gta_number"), 40)
    gta_series = herd._clean(payload.get("gta_series"), 10)
    gta_valid = herd.parse_day(payload["gta_valid_until"], "a validade da GTA") if payload.get("gta_valid_until") else None
    nfe = herd._clean(payload.get("nfe_number"), 60)
    waits = purpose == "abate" and mode == "arroba"

    everyone = herd._active(db, farm)
    selling = {a.id for a in animals}
    lots = {lot.id: lot for lot in herd._lots(db, farm)}
    lines = [{"label": "Rebanho da fazenda", "value": f"{fmt_int(len(everyone))} → {fmt_int(len(everyone) - len(animals))} cabeças"}]
    for lot_id, n in Counter(a.lot_id for a in animals).most_common():
        if lot_id in lots:
            have = sum(1 for a in everyone if a.lot_id == lot_id)
            lines.append({"label": f"Lote {lots[lot_id].name}", "value": f"{have} → {have - n} {'animal' if have - n == 1 else 'animais'}"})
    pl, _w = herd._pasture_impact(db, farm, everyone, animals, None, today)
    lines += pl
    lines.append({"label": "Peso vivo", "value": f"{fmt_num(live, 0)} kg · {fmt_num(live / ARROBA_LIVE_KG, 1)} @"})
    if v["arrobas"]:
        lines.append({"label": f"Arrobas de carcaça estimadas (rendimento {fmt_num(yield_pct, 1)}%)", "value": f"{fmt_num(v['arrobas'], 1)} @"})
    price_txt = {"arroba": f"{money(price)} a arroba", "kg": f"{money(price)} o kg", "cabeca": f"{money(price)} a cabeça"}[mode]
    lines.append({"label": f"Valor bruto ({price_txt})", "value": money(v["gross"])})
    if v["funrural"]:
        lines.append({"label": f"Funrural retido ({fmt_num(funrural_pct, 1)}%)", "value": "− " + money(v["funrural"])})
    lines.append({"label": "Deve entrar" + (" (estimado)" if waits else ""), "value": money(v["net"])})
    if account:
        lines.append({"label": f"Conta a receber · {account.account_name}", "value": f"{money(v['net'])} · {fmt_day(due)}"})
    lines.append({"label": "GTA", "value": f"{gta}{' · série ' + gta_series if gta_series else ''}" if gta else "sem número"})
    if nfe:
        lines.append({"label": "Nota fiscal", "value": nfe})
    cost = _costs(db, animals)
    if cost:
        lines.append({"label": "Custo de compra e sanidade desses animais", "value": money(cost)})
        lines.append({"label": "Margem estimada", "value": money(v["net"] - cost)})
    warnings = []
    if not gta:
        warnings.append("Transporte de gado pede GTA. Anote o número para ficar no histórico (pode anexar o PDF depois).")
    if not account:
        warnings.append("Sem conta do Financeiro escolhida: a conta a receber não será lançada.")
    if blocked:
        warnings.append(f"{len(blocked)} {'animal está' if len(blocked) == 1 else 'animais estão'} em carência. Para {PURPOSES[purpose].lower()} pode, mas avise o comprador.")
    if missing and total_kg:
        warnings.append(f"{len(missing)} sem pesagem: o peso de cada um sai da média do embarque.")
    if waits:
        warnings.append("O valor final fecha com o romaneio do frigorífico (Fechar abate).")
    if not confirm:
        return {"lines": lines, "warnings": warnings, "net": v["net"], "heads": len(animals)}

    sale = LivestockSale(
        organization_id=farm.organization_id, farm_id=farm.id, sale_date=day, buyer_id=buyer.id if buyer else None, buyer_name=buyer_name,
        buyer_city=buyer_city, purpose=purpose, price_mode=mode, price=price, yield_pct=yield_pct, funrural_pct=funrural_pct,
        head_count=len(animals), live_kg=round(live, 1), gross=v["gross"], net=v["net"], estimated_net=v["net"],
        status="romaneio" if waits else "fechada", closed_on=None if waits else day, due_date=due if account else None,
        gta_number=gta, gta_series=gta_series, gta_valid_until=gta_valid, nfe_number=nfe, notes=herd._clean(payload.get("notes")),
        created_by_user_id=user_id, created_at=herd._now(), updated_at=herd._now())
    db.add(sale)
    db.flush()
    known = sum(kg[a.id][1] for a in animals if a.id in kg)
    avg_missing = (live - known) / len(missing) if missing and live > known else None
    scale = live / known if not missing and known and total_kg else 1.0
    for a in animals:
        w = kg[a.id][1] * scale if a.id in kg else avg_missing
        sale.items.append(LivestockSaleItem(animal_id=a.id, lot_id=a.lot_id, live_kg=round(w, 1) if w else None, created_at=herd._now(), updated_at=herd._now()))
        a.status = "vendido"
        a.exit_date = day
        a.exit_cause = f"Venda · {buyer_name}"[:80]
        a.updated_at = herd._now()
        a.version = (a.version or 1) + 1
    herd._record(db, farm, "venda", day, animals, user_id, destination=buyer_name[:160], gta_number=gta,
                 details=f"{PURPOSES[purpose]} · {money(v['net'])}"[:300])
    if account:
        tx = _finance(db, farm, kind="receita", account=account, day=day, amount=v["net"], category="Venda Pecuária",
                      what=f"Venda de gado — {len(animals)} cabeças ({PURPOSES[purpose].lower()})", who=buyer_name, doc=nfe,
                      installments=[(due, v["net"])])
        sale.finance_transaction_id = tx.id
    db.flush()
    msg = f"Venda registrada: {len(animals)} {'cabeça' if len(animals) == 1 else 'cabeças'} para {buyer_name}."
    return {"ok": True, "message": msg, "sale_id": sale.id}


def _tx_open(db: Session, tx_id: int | None) -> bool:
    if not tx_id:
        return False
    tx = db.get(FinanceTransaction, tx_id)
    return bool(tx) and not any((i.status or "").lower() == "pago" for i in (tx.installments or []))


def _receivable(db: Session, sales) -> tuple[float, int]:
    total, n = 0.0, 0
    for s in sales:
        if not s.finance_transaction_id:
            continue
        tx = db.get(FinanceTransaction, s.finance_transaction_id)
        if not tx:
            continue
        rest = sum(_f(i.amount) for i in (tx.installments or []) if (i.status or "").lower() != "pago")
        if rest > 0.009:
            total += rest
            n += 1
    return round(total, 2), n


def _sale_status(db: Session, s: LivestockSale, today: date) -> tuple[str, str, str]:
    if s.status == "romaneio":
        return "romaneio", "warn", "Esperando o romaneio"
    if s.finance_transaction_id:
        tx = db.get(FinanceTransaction, s.finance_transaction_id)
        if tx:
            open_ = [i for i in (tx.installments or []) if (i.status or "").lower() != "pago"]
            if not open_:
                return "paga", "ok", "Paga"
            due = min(i.due_date for i in open_)
            return "receber", ("err" if due < today else "info"), f"A receber {fmt_day(due, year=False)}"
    return "fechada", "mute", "Fechada"


def _docs(db: Session, owner_type: str, ids) -> dict[int, list[dict]]:
    ids = list(ids)
    out: dict[int, list[dict]] = {}
    if not ids:
        return out
    for d in (db.query(LivestockDocument.id, LivestockDocument.owner_id, LivestockDocument.kind, LivestockDocument.filename)
              .filter(LivestockDocument.owner_type == owner_type, LivestockDocument.owner_id.in_(ids)).order_by(LivestockDocument.id)):
        out.setdefault(d.owner_id, []).append({"id": d.id, "kind": DOC_KINDS.get(d.kind, d.kind), "name": d.filename})
    return out


def sales_summary(db: Session, farm: Farm, today: date) -> dict:
    sales = db.query(LivestockSale).filter(LivestockSale.farm_id == farm.id).order_by(LivestockSale.sale_date.desc(), LivestockSale.id.desc()).all()
    year = [s for s in sales if s.sale_date.year == today.year]
    closed_abate = [s for s in year if s.price_mode == "arroba" and s.status == "fechada" and s.carcass_kg]
    arrobas = sum(_f(s.carcass_kg) / ARROBA_CARCASS_KG for s in closed_abate)
    avg_price = sum(_f(s.gross) for s in closed_abate) / arrobas if arrobas else None
    receivable, n_rec = _receivable(db, sales)
    animals = herd._active(db, farm)
    ready = _ready_ids(db, farm, animals, herd.last_weights(db, farm.id), health.carence_by_animal(db, farm, today))
    docs = _docs(db, "venda", [s.id for s in sales])
    rows, counts = [], Counter()
    for s in sales[:200]:
        key, tone, label = _sale_status(db, s, today)
        counts[key] += 1
        rows.append({"id": s.id, "date": fmt_day(s.sale_date), "buyer": s.buyer_name, "city": s.buyer_city or "", "purpose": PURPOSES.get(s.purpose, s.purpose),
                     "heads": s.head_count, "value": money(_f(s.net)), "estimated": s.status == "romaneio", "gta": s.gta_number or "",
                     "gta_series": s.gta_series or "", "nfe": s.nfe_number or "", "status": key, "tone": tone, "label": label,
                     "docs": docs.get(s.id, []), "price": f"{money(_f(s.price))} / {'@' if s.price_mode == 'arroba' else ('kg' if s.price_mode == 'kg' else 'cabeça')}",
                     "live": f"{fmt_num(_f(s.live_kg), 0)} kg" if s.live_kg else "—", "funrural": f"{fmt_num(_f(s.funrural_pct), 1)}%"})
    return {
        "year_heads": sum(s.head_count for s in year), "year_value": money(sum(_f(s.net) for s in year)),
        "avg_price": f"{money(avg_price)} / @" if avg_price else "—", "receivable": money(receivable), "receivable_n": n_rec,
        "ready": len(ready), "rows": rows, "counts": dict(counts), "waiting": counts.get("romaneio", 0),
    }


# ---------------------------------------------------------------- fechamento do abate (romaneio)


def close_state(db: Session, farm: Farm, sale_id: int) -> dict:
    sale = _sale(db, farm, sale_id)
    items = []
    for it in sale.items:
        a = it.animal
        items.append({"id": it.id, "animal_id": it.animal_id, "tag": herd.tag_label(a) if a else "?", "live": _f(it.live_kg) or None,
                      "carcass": _f(it.carcass_kg) or None, "grading": it.grading or ""})
    return {"sale": {"id": sale.id, "buyer": sale.buyer_name, "date": fmt_day(sale.sale_date), "heads": sale.head_count, "gta": sale.gta_number or "",
                     "nfe": sale.nfe_number or "", "price": _f(sale.price), "yield": _f(sale.yield_pct), "funrural": _f(sale.funrural_pct),
                     "estimated": _f(sale.estimated_net), "net": _f(sale.net), "status": sale.status, "live": _f(sale.live_kg),
                     "mode": sale.price_mode},
            "items": items, "farm_yield": _avg_yield(db, farm, exclude_id=sale.id)}


def _sale(db: Session, farm: Farm, sale_id) -> LivestockSale:
    sale = db.query(LivestockSale).filter(LivestockSale.id == herd._opt_id(sale_id), LivestockSale.farm_id == farm.id).first()
    if sale is None:
        raise HerdError("Venda não encontrada.")
    return sale


def close_preview(db: Session, farm: Farm, sale_id, payload: dict, today: date, *, confirm: bool = False) -> dict:
    sale = _sale(db, farm, sale_id)
    if sale.price_mode != "arroba":
        raise HerdError("Só a venda por arroba de carcaça fecha pelo romaneio.")
    by_item = {it.id: it for it in sale.items}
    rows = payload.get("rows") or []
    carcass_total, matched, extra = 0.0, {}, 0
    for r in rows:
        c = _num(r.get("carcass_kg"), "a carcaça")
        if not c:
            continue
        if c < 40 or c > 800:
            raise HerdError(f"Confira a carcaça de {r.get('label') or 'uma linha'}: {fmt_num(c, 1)} kg.")
        carcass_total += c
        iid = herd._opt_id(r.get("item_id"))
        if iid:
            if iid not in by_item:
                raise HerdError("Linha do romaneio com animal que não está nesta venda.")
            if iid in matched:
                raise HerdError(f"O brinco {herd.tag_label(by_item[iid].animal)} aparece duas vezes no romaneio.")
            matched[iid] = (c, herd._clean(r.get("grading"), 80))
        else:
            extra += 1
    total_override = _num(payload.get("total_carcass_kg"), "a carcaça total")
    if total_override:
        carcass_total = total_override
    if carcass_total <= 0:
        raise HerdError("Informe a carcaça de cada animal ou a carcaça total do romaneio.")
    if len(matched) + extra > sale.head_count:
        raise HerdError(f"O romaneio tem mais linhas ({len(matched) + extra}) que animais na venda ({sale.head_count}).")
    gross = round(carcass_total / ARROBA_CARCASS_KG * _f(sale.price), 2)
    funrural = round(gross * _f(sale.funrural_pct) / 100, 2)
    net = round(gross - funrural, 2)
    live = _f(sale.live_kg)
    real_yield = carcass_total / live * 100 if live else None
    farm_before = _avg_yield(db, farm, exclude_id=sale.id)
    lines = [
        {"label": "Carcaça total", "value": f"{fmt_num(carcass_total, 1)} kg · {fmt_num(carcass_total / ARROBA_CARCASS_KG, 1)} @"},
        {"label": "Rendimento real", "value": f"{fmt_num(real_yield, 1)}% (esperado {fmt_num(_f(sale.yield_pct), 1)}%)" if real_yield else "—"},
        {"label": "Valor da venda", "value": f"{money(_f(sale.net))} → {money(net)}"},
    ]
    if funrural:
        lines.append({"label": f"Funrural retido ({fmt_num(_f(sale.funrural_pct), 1)}%)", "value": "− " + money(funrural)})
    if sale.finance_transaction_id:
        lines.append({"label": "Conta a receber no Financeiro", "value": "ajustada" if _tx_open(db, sale.finance_transaction_id) else "já recebida: ajuste lá"})
    if matched:
        lines.append({"label": f"Ficha de {len(matched)} {'animal' if len(matched) == 1 else 'animais'}", "value": "ganha carcaça e tipificação"})
    warnings = []
    diff = net - _f(sale.estimated_net)
    if abs(diff) >= 0.01:
        warnings.append(f"Diferença para o estimado: {'+' if diff > 0 else '−'}{money(abs(diff))}.")
    if extra:
        left = sale.head_count - len(matched)
        warnings.append(f"{extra} {'linha veio' if extra == 1 else 'linhas vieram'} sem brinco. Escolha o animal de cada uma ({left} sem par) ou deixe assim: o total da venda não muda.")
    if sale.nfe_number and abs(net - _f(sale.net)) >= 0.01:
        warnings.append(f"O valor ficou diferente da nota {sale.nfe_number}. Confira com o contador se precisa de nota complementar.")
    if not confirm:
        return {"lines": lines, "warnings": warnings, "real_yield": real_yield, "net": net, "farm_yield": farm_before}

    for it in sale.items:
        c = matched.get(it.id)
        it.carcass_kg = c[0] if c else None
        it.grading = c[1] if c else None
        it.updated_at = herd._now()
    sale.carcass_kg = round(carcass_total, 1)
    sale.gross, sale.net = gross, net
    sale.status = "fechada"
    sale.closed_on = today
    sale.updated_at = herd._now()
    sale.version = (sale.version or 1) + 1
    if sale.finance_transaction_id and _tx_open(db, sale.finance_transaction_id):
        tx = db.get(FinanceTransaction, sale.finance_transaction_id)
        account = db.get(FinanceAccount, tx.finance_account_id)
        _finance(db, farm, kind="receita", account=account, day=tx.launch_date, amount=net, category=tx.category, what=tx.product_service,
                 who=tx.counterparty_name or sale.buyer_name, doc=tx.document_number, installments=[(sale.due_date or tx.launch_date, net)], tx=tx)
    db.flush()
    return {"ok": True, "message": f"Abate fechado: {money(net)} ({fmt_num(carcass_total / ARROBA_CARCASS_KG, 1)} @ de carcaça)."}


def read_romaneio(db: Session, farm: Farm, sale_id, filename: str, content: bytes) -> dict:
    """Lê a planilha do romaneio: colunas Brinco (ou Sequência), Carcaça (kg) e Tipificação."""
    from app.services.livestock_import import _read_table

    sale = _sale(db, farm, sale_id)
    table = [r for r in _read_table(filename, content) if any(str(c or "").strip() for c in r)]
    if len(table) < 2:
        raise HerdError("A planilha está vazia. Use colunas Brinco, Carcaça e Tipificação.")
    head = [_norm(c) for c in table[0]]

    def col(*keys):
        return next((i for i, h in enumerate(head) if any(k in h for k in keys)), None)
    c_tag, c_seq = col("brinco", "identific"), col("sequen", "seq", "ordem")
    c_kg, c_grade = col("carcaca", "peso", "kg"), col("tipific", "classif", "acabamento")
    if c_kg is None:
        raise HerdError("Não achei a coluna da carcaça. Use um cabeçalho como “Carcaça (kg)”.")
    by_tag = {(it.animal.tag or "").lstrip("0").lower(): it for it in sale.items if it.animal and it.animal.tag}
    rows, problems = [], []
    for n, r in enumerate(table[1:], start=2):
        get = lambda i: (str(r[i]).strip() if i is not None and i < len(r) and r[i] is not None else "")
        kg = _num(get(c_kg), "a carcaça")
        if not kg:
            problems.append(f"Linha {n}: sem carcaça.")
            continue
        tag = get(c_tag)
        it = by_tag.get(tag.lstrip("0").lower()) if tag else None
        rows.append({"item_id": it.id if it else None, "label": herd.tag_label(it.animal) if it else (f"Brinco {tag}" if tag else f"Sequência {get(c_seq) or n - 1}"),
                     "carcass_kg": kg, "grading": get(c_grade)})
        if tag and not it:
            problems.append(f"Linha {n}: brinco {tag} não está nesta venda.")
    return {"ok": True, "rows": rows, "problems": problems}


# ---------------------------------------------------------------- compra


def purchase_state(db: Session, farm: Farm, today: date) -> dict:
    lots = herd._lots(db, farm)
    pastures = herd._pastures(db, farm)
    animals = herd._active(db, farm)
    tags = sorted((a.tag for a in animals if a.tag and a.tag.isdigit()), key=int)
    return {"lots": [{"id": lot.id, "name": lot.name, "pasture_id": lot.pasture_id} for lot in lots],
            "pastures": [{"id": p.id, "name": p.name} for p in pastures],
            "cats": [{"key": k, "label": label} for k, label, _s, _c in BUY_CATS], "modes": BUY_MODES, "accounts": _accounts(db, farm),
            "next_tag": str(int(tags[-1]) + 1).zfill(len(tags[-1])) if tags else "", "quarantine_days": QUARANTINE_DAYS}


def _tags(start: str, n: int) -> list[str]:
    s = (start or "").strip()
    if not s.isdigit():
        raise HerdError("O brinco inicial precisa ser um número (ex.: 1501).")
    width = len(s)
    return [str(int(s) + i).zfill(width) for i in range(n)]


def purchase_preview(db: Session, farm: Farm, payload: dict, today: date, *, confirm: bool = False, user_id: int | None = None) -> dict:
    day = herd.parse_day(payload.get("date") or today, "a data da chegada")
    if day > today:
        raise HerdError("A data da chegada não pode ser depois de hoje.")
    seller = herd._clean(payload.get("seller_name"), 180)
    if not seller:
        raise HerdError("Escreva quem vendeu o gado.")
    groups = []
    for g in payload.get("groups") or []:
        key = g.get("cat")
        heads = int(_num(g.get("heads"), "as cabeças") or 0)
        if not heads and not g.get("kg"):
            continue
        if key not in BUY_CAT:
            raise HerdError("Escolha a categoria de cada linha.")
        if heads <= 0 or heads > 5000:
            raise HerdError(f"Confira as cabeças de {BUY_CAT[key][0].split(' (')[0].lower()}.")
        kg = _num(g.get("kg"), "o peso total")
        if kg is not None and not (15 * heads <= kg <= 1500 * heads):
            raise HerdError(f"Confira o peso total de {BUY_CAT[key][0].split(' (')[0].lower()}: dá {fmt_num(kg / heads, 0)} kg por cabeça.")
        groups.append({"cat": key, "heads": heads, "kg": kg})
    if not groups:
        raise HerdError("Diga o que veio: categoria e quantas cabeças.")
    heads = sum(g["heads"] for g in groups)
    mode = payload.get("price_mode") if payload.get("price_mode") in BUY_MODES else "kg"
    price = _pos(payload.get("price"), "o preço")
    total_kg = sum(g["kg"] or 0 for g in groups)
    if mode != "cabeca" and any(g["kg"] is None for g in groups):
        raise HerdError("Para preço por kg ou arroba, informe o peso total de cada linha.")
    animals_value = {"kg": total_kg * price, "arroba": total_kg / ARROBA_LIVE_KG * price, "cabeca": heads * price}[mode]
    freight = _num(payload.get("freight"), "o frete") or 0.0
    commission = _num(payload.get("commission"), "a comissão") or 0.0
    total = round(animals_value + freight + commission, 2)
    per_head = total / heads
    n_inst = max(1, int(_num(payload.get("installments"), "as parcelas") or 1))
    if n_inst > 24:
        raise HerdError("No máximo 24 parcelas.")
    first_due = herd.parse_day(payload["first_due"], "o primeiro vencimento") if payload.get("first_due") else None
    if n_inst > 1 and not first_due:
        raise HerdError("Com mais de uma parcela, informe o primeiro vencimento.")
    account = _account(db, farm, payload.get("account_id"))
    gta = herd._clean(payload.get("gta_number"), 40)

    tag_mode = payload.get("tag_mode") if payload.get("tag_mode") in ("seq", "later") else "seq"
    tags = _tags(payload.get("tag_start"), heads) if tag_mode == "seq" else [None] * heads
    if tag_mode == "seq":
        taken = {t for (t,) in db.query(LivestockAnimal.tag).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo",
                                                                     LivestockAnimal.tag.in_(tags)).all()}
        if taken:
            raise HerdError(f"Já existe animal com o brinco {', '.join(sorted(taken)[:5])}. Comece de outro número.")
    lot = None
    new_lot = herd._clean(payload.get("new_lot_name"), 80)
    if new_lot:
        if db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id, LivestockLot.name == new_lot).first():
            raise HerdError(f"Já existe um lote chamado {new_lot}.")
    elif herd._opt_id(payload.get("lot_id")):
        lot = herd._get(db, LivestockLot, farm, payload.get("lot_id"), "Lote não encontrado.")
    pasture = herd._get(db, LivestockPasture, farm, payload.get("pasture_id"), "Pasto não encontrado.") if herd._opt_id(payload.get("pasture_id")) else (lot.pasture if lot else None)
    quarantine = bool(payload.get("quarantine"))
    q_until = day + timedelta(days=QUARANTINE_DAYS) if quarantine else None

    new = []
    k = 0
    for g in groups:
        label, sex, cat = BUY_CAT[g["cat"]]
        for _ in range(g["heads"]):
            new.append(LivestockAnimal(organization_id=farm.organization_id, farm_id=farm.id, tag=tags[k], sex=sex, category_hint=cat,
                                       origin="comprado", is_breeder=cat == "touro", has_calved=cat == "vaca", status="ativo",
                                       lot_id=lot.id if lot else None))
            new[-1]._kg = g["kg"] / g["heads"] if g["kg"] else None
            k += 1
    everyone = herd._active(db, farm)
    lines = [{"label": "Rebanho da fazenda", "value": f"{fmt_int(len(everyone))} → {fmt_int(len(everyone) + heads)} cabeças"}]
    cats = ", ".join(f"{g['heads']} {BUY_CAT[g['cat']][0].split(' (')[0].lower()}{'s' if g['heads'] > 1 and not BUY_CAT[g['cat']][0].split(' (')[0].endswith('s') else ''}" for g in groups)
    if new_lot:
        lines.append({"label": f"Lote novo {new_lot}", "value": cats})
    elif lot:
        have = sum(1 for a in everyone if a.lot_id == lot.id)
        lines.append({"label": f"Lote {lot.name}", "value": f"{have} → {have + heads} animais"})
    if tag_mode == "seq":
        lines.append({"label": "Brincos", "value": f"{tags[0]} a {tags[-1]}" if heads > 1 else tags[0]})
    else:
        lines.append({"label": "Brincos", "value": "colocar depois, no curral"})
    warnings = []
    if pasture:
        pl, pw = herd._pasture_impact(db, farm, everyone, new, pasture, today)
        lines += pl
        warnings += pw
    if total_kg:
        lines.append({"label": "Peso na chegada", "value": f"{fmt_num(total_kg, 0)} kg · média {fmt_num(total_kg / heads, 0)} kg"})
    lines.append({"label": "Valor dos animais", "value": money(animals_value)})
    if freight:
        lines.append({"label": "Frete", "value": money(freight)})
    if commission:
        lines.append({"label": "Comissão", "value": money(commission)})
    lines.append({"label": "Custo total", "value": f"{money(total)} · {money(per_head)} por cabeça"})
    if total_kg:
        lines.append({"label": "Por arroba viva", "value": money(total / (total_kg / ARROBA_LIVE_KG))})
    inst = []
    if account:
        payable = round(animals_value + commission, 2)
        if first_due:
            inst = _split(payable, n_inst, first_due)
            val = f"{n_inst} × {money(inst[0][1])} · {', '.join(fmt_day(d, year=False) for d, _ in inst[:4])}{'…' if n_inst > 4 else ''}" if n_inst > 1 else f"{money(payable)} · {fmt_day(first_due)}"
        else:
            val = f"{money(payable)} · pago na chegada"
        lines.append({"label": f"Contas a pagar · {account.account_name}", "value": val})
        if freight:
            lines.append({"label": "Frete no Financeiro", "value": f"{money(freight)} · pago na chegada"})
    else:
        warnings.append("Sem conta do Financeiro escolhida: a compra não entra em contas a pagar.")
    if quarantine:
        lines.append({"label": "Quarentena", "value": f"até {fmt_day(q_until)} · vermifugar e vacinar na chegada"})
    lines.append({"label": "Custo de entrada por cabeça", "value": f"{money(per_head)} (vai para a ficha)"})
    if not gta:
        warnings.append("Gado que chega de fora vem com GTA. Anote o número para ficar no histórico.")
    if not confirm:
        return {"lines": lines, "warnings": warnings, "total": total}

    if new_lot:
        lot = LivestockLot(organization_id=farm.organization_id, farm_id=farm.id, name=new_lot, pasture_id=pasture.id if pasture else None,
                           pasture_since=day if pasture else None, is_active=True, created_at=herd._now(), updated_at=herd._now())
        db.add(lot)
        db.flush()
    p = LivestockPurchase(
        organization_id=farm.organization_id, farm_id=farm.id, arrival_date=day, seller_name=seller, seller_city=herd._clean(payload.get("seller_city"), 120),
        description=herd._clean(payload.get("description"), 160) or cats[:160], categories=json.dumps(groups, ensure_ascii=False), head_count=heads,
        total_kg=round(total_kg, 1) if total_kg else None, price_mode=mode, price=price, animals_value=round(animals_value, 2), freight=freight,
        commission=commission, total_cost=total, installments=n_inst if first_due else 1, first_due=first_due, gta_number=gta,
        gta_series=herd._clean(payload.get("gta_series"), 10), nfe_number=herd._clean(payload.get("nfe_number"), 60), lot_id=lot.id if lot else None,
        pasture_id=pasture.id if pasture else None, quarantine_until=q_until, notes=herd._clean(payload.get("notes")), created_by_user_id=user_id,
        created_at=herd._now(), updated_at=herd._now())
    db.add(p)
    db.flush()
    for a in new:
        kg = a._kg
        a.lot_id = lot.id if lot else None
        a.pasture_id = pasture.id if pasture else None
        a.purchase_id = p.id
        a.entry_cost = round(per_head, 2)
        a.notes = f"Comprado de {seller} em {fmt_day(day)}"
        a.created_at = a.updated_at = herd._now()
        db.add(a)
        db.flush()
        if kg:
            db.add(LivestockWeighing(organization_id=farm.organization_id, farm_id=farm.id, animal_id=a.id, weigh_date=day, weight_kg=round(kg, 1),
                                     lot_id=a.lot_id, source="compra", created_at=herd._now(), updated_at=herd._now()))
    herd._record(db, farm, "entrada", day, new, user_id, destination=f"Compra · {seller}"[:160], gta_number=gta, to_lot_id=lot.id if lot else None,
                 to_pasture_id=pasture.id if pasture else None, details=f"{cats} · {money(total)}"[:300])
    if account:
        tx = _finance(db, farm, kind="despesa", account=account, day=day, amount=round(animals_value + commission, 2), category="Compra de Animais",
                      what=f"Compra de gado — {heads} cabeças", who=seller, doc=p.nfe_number, installments=inst or None)
        p.finance_transaction_id = tx.id
        if freight:
            ft = _finance(db, farm, kind="despesa", account=account, day=day, amount=freight, category="Fretes", what=f"Frete da compra de gado ({heads} cabeças)",
                          who=seller, doc=None, installments=None)
            p.freight_transaction_id = ft.id
    if quarantine:
        health._task(db, farm, f"Quarentena: vermifugar e vacinar a compra de {seller}", day, None, lot.id if lot else None, heads, None)
        health._task(db, farm, f"Fim da quarentena da compra de {seller}", q_until, None, lot.id if lot else None, heads, None)
    db.flush()
    return {"ok": True, "message": f"Compra registrada: {heads} {'cabeça entrou' if heads == 1 else 'cabeças entraram'} no rebanho.", "purchase_id": p.id}


def purchases_summary(db: Session, farm: Farm, today: date) -> dict:
    rows_db = db.query(LivestockPurchase).filter(LivestockPurchase.farm_id == farm.id).order_by(LivestockPurchase.arrival_date.desc(), LivestockPurchase.id.desc()).all()
    year = [p for p in rows_db if p.arrival_date.year == today.year]
    kg = sum(_f(p.total_kg) for p in year if p.total_kg)
    payable = 0.0
    n_pay = 0
    docs = _docs(db, "compra", [p.id for p in rows_db])
    rows = []
    quarantine = 0
    for p in rows_db[:200]:
        tone, label = "mute", "Registrada"
        if p.finance_transaction_id:
            tx = db.get(FinanceTransaction, p.finance_transaction_id)
            rest = sum(_f(i.amount) for i in (tx.installments or []) if (i.status or "").lower() != "pago") if tx else 0
            if rest > 0.009:
                payable += rest
                n_pay += 1
                tone, label = "info", "A pagar"
            else:
                tone, label = "ok", "Paga"
        if p.quarantine_until and p.quarantine_until >= today:
            quarantine += p.head_count
            tone, label = "warn", f"Quarentena até {fmt_day(p.quarantine_until, year=False)}"
        rows.append({"id": p.id, "date": fmt_day(p.arrival_date), "seller": p.seller_name, "city": p.seller_city or "", "what": p.description or "",
                     "heads": p.head_count, "avg": f"{fmt_num(_f(p.total_kg) / p.head_count, 0)} kg" if p.total_kg else "—", "value": money(_f(p.total_cost)),
                     "gta": p.gta_number or "", "nfe": p.nfe_number or "", "tone": tone, "label": label, "docs": docs.get(p.id, [])})
    year_value = sum(_f(p.animals_value) for p in year if p.price_mode != "cabeca" and p.total_kg)
    return {"year_heads": sum(p.head_count for p in year), "year_value": money(sum(_f(p.total_cost) for p in year)),
            "avg_kg": f"{money(year_value / kg)} / kg" if kg and year_value else "—", "payable": money(round(payable, 2)), "payable_n": n_pay,
            "quarantine": quarantine, "rows": rows}


# ---------------------------------------------------------------- documentos (PDF da GTA, da nota, do romaneio)


def save_document(db: Session, farm: Farm, owner_type: str, owner_id, kind: str, filename: str, content_type: str, content: bytes) -> LivestockDocument:
    if owner_type not in ("venda", "compra") or kind not in DOC_KINDS:
        raise HerdError("Documento inválido.")
    model = LivestockSale if owner_type == "venda" else LivestockPurchase
    owner = db.query(model).filter(model.id == herd._opt_id(owner_id), model.farm_id == farm.id).first()
    if owner is None:
        raise HerdError("Venda ou compra não encontrada.")
    if not content:
        raise HerdError("O arquivo está vazio.")
    if len(content) > DOC_MAX_BYTES:
        raise HerdError("O arquivo passa de 8 MB. Envie um PDF ou foto menor.")
    ok_types = ("application/pdf", "image/jpeg", "image/png", "image/webp")
    ctype = (content_type or "").lower()
    if ctype not in ok_types:
        raise HerdError("Envie PDF ou foto (JPG ou PNG).")
    doc = LivestockDocument(organization_id=farm.organization_id, farm_id=farm.id, owner_type=owner_type, owner_id=owner.id, kind=kind,
                            filename=(filename or "documento")[:255], content_type=ctype, file_data=content, created_at=herd._now())
    db.add(doc)
    db.flush()
    return doc


def get_document(db: Session, farm: Farm, doc_id) -> LivestockDocument:
    doc = db.query(LivestockDocument).filter(LivestockDocument.id == herd._opt_id(doc_id), LivestockDocument.farm_id == farm.id).first()
    if doc is None:
        raise HerdError("Documento não encontrado.")
    return doc


def animal_trade(db: Session, farm: Farm, animal: LivestockAnimal) -> dict:
    """Compra e venda na ficha do animal."""
    out = {"entry_cost": money(_f(animal.entry_cost)) if animal.entry_cost else None, "purchase": None, "sale": None}
    if animal.purchase_id:
        p = db.get(LivestockPurchase, animal.purchase_id)
        if p:
            out["purchase"] = f"Comprado de {p.seller_name} em {fmt_day(p.arrival_date)}" + (f" · GTA {p.gta_number}" if p.gta_number else "")
    it = db.query(LivestockSaleItem).filter(LivestockSaleItem.animal_id == animal.id).order_by(LivestockSaleItem.id.desc()).first()
    if it:
        s = db.get(LivestockSale, it.sale_id)
        text = f"Vendido para {s.buyer_name} em {fmt_day(s.sale_date)}"
        if it.carcass_kg:
            y = f" · rendimento {fmt_num(_f(it.carcass_kg) / _f(it.live_kg) * 100, 1)}%" if it.live_kg else ""
            text += f" · carcaça {fmt_num(_f(it.carcass_kg), 1)} kg{y}" + (f" · {it.grading}" if it.grading else "")
        out["sale"] = text
    return out
