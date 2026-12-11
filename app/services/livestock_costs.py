"""SiSFarm Pecuária — etapa 6: custos e indicadores.

O custo se junta sozinho: compra do gado (custo de entrada por cabeça), vacinas e remédios aplicados (custo do estoque),
sêmen gasto nas inseminações do curral. O que foi pago no Financeiro sem lote (salário, diesel, adubo do pasto...) e o
que saiu do estoque para o gado sem lote entram pelo rateio (LivestockCostShare); no Financeiro nada muda.

Custo da @ produzida = gasto no período, sem a compra dos animais ÷ arrobas ganhas (30 kg de peso vivo = 1 @).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.finance_transaction import FinanceTransaction
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockBreedingEvent, LivestockCostShare, LivestockFeeding, LivestockLot, LivestockTagEvent,
                                  LivestockMovement, LivestockPasture, LivestockPurchase, LivestockSale, LivestockSaleItem,
                                  LivestockSession, LivestockWeighing)
from app.models.stock_output import StockOutput
from app.services import livestock_breeding as breeding
from app.services import livestock_herd as herd
from app.services.livestock_herd import HerdError

KG_PER_AT = 30.0  # 30 kg de peso vivo ≈ 1 arroba (15 kg de carcaça)
CARCASS_AT = 15.0
YIELD = 0.52  # rendimento de carcaça usado na previsão de venda
PERIODS = {"12m": "Últimos 12 meses", "ano": "Este ano", "ano_passado": "Ano passado"}
CATS = {  # chave: (rótulo, explicação, ícone, tom, cor)
    "compra": ("Compra de gado", "entra no lote no dia da compra, com frete e GTA", "truck", "brown", "#7A4E22"),
    "nutricao": ("Nutrição", "sal e ração que saíram do estoque para o gado", "leaf", "green", "#446A36"),
    "mao_obra": ("Mão de obra", "diárias e salários da pecuária · rateado", "people", "warn", "#D18A00"),
    "pasto": ("Pasto e manutenção", "adubo, cerca, diesel · rateado", "grass", "info", "#1F5FA8"),
    "sanidade": ("Sanidade", "vacinas e remédios aplicados, pelo custo do estoque", "syringe", "ok", "#1F7A3A"),
    "reproducao": ("Reprodução", "sêmen e hormônios da IATF", "heart", "pink", "#A3366B"),
    "outros": ("Outras despesas", "energia, taxas e o resto · rateado", "coin", "mute", "#7A857E"),
}
SHARE_METHODS = {"ua": ("Pelo tamanho (UA)", "boi pesado paga mais que bezerro"), "cabeca": ("Por cabeça", "cada animal paga igual"),
                 "area": ("Pela área do pasto", "para adubo e cerca"), "manual": ("Eu escolho", "em % para cada lote")}
# Categorias do Financeiro que nunca são despesa do gado a ratear (lavoura, investimento, dívida, imposto de renda...).
NOT_CATTLE = {"Adjuvante", "Fungicida", "Herbicida", "Inseticida", "Outros Defensivos", "Secagem de Grãos", "Sementes e Mudas",
              "Compra de Animais", "Amortização de Empréstimos", "Aquisição de Imóveis", "Aquisição de Máquinas e Implementos",
              "Aquisição de Veículos", "Financiamentos", "IRPF, IRPJ ou CSLL", "Dedução de Receita de Venda",
              "Devolução/Cancelamento de Venda", "Adiantamento a trabalhadores", "Comercialização"}
FIN_CAT = {"Mão de obra": "mao_obra", "Encargos Sociais": "mao_obra", "Serviços Terceirizados": "mao_obra",
           "Combustíveis": "pasto", "Lubrificantes": "pasto", "Fertilizantes": "pasto", "Corretivos de Solo": "pasto", "Preparo do Solo": "pasto",
           "Arrendamento de Terra": "pasto", "Manutenção de Benfeitorias": "pasto", "Construção de Benfeitorias": "pasto",
           "Manutenção de Máquinas e Equipamentos": "pasto", "Peças de Máquinas e Equipamentos": "pasto", "Irrigação": "pasto",
           "Acaricida": "sanidade", "Outros Custos de Insumos": "nutricao"}


def money(v: float, cents: bool = False) -> str:
    text = f"{abs(v):,.2f}" if cents else f"{abs(v):,.0f}"
    text = "R$ " + text.replace(",", "X").replace(".", ",").replace("X", ".")
    return ("− " if v < -0.004 else "") + text


def short_money(v: float) -> str:
    if abs(v) >= 1_000_000:
        return f"R$ {herd.fmt_num(v / 1_000_000, 1)} mi"
    if abs(v) >= 10_000:
        return f"R$ {herd.fmt_num(v / 1000, 0)} mil"
    return money(v)


def period(key: str | None, today: date) -> tuple[str, date, date]:
    key = key if key in PERIODS else "12m"
    if key == "ano":
        return key, date(today.year, 1, 1), today
    if key == "ano_passado":
        return key, date(today.year - 1, 1, 1), date(today.year - 1, 12, 31)
    return key, today - timedelta(days=364), today


def _months(start: date, end: date) -> float:
    return max(((end - start).days + 1) / 30.4, 1.0)


def _fin_cat(category: str | None) -> str:
    return FIN_CAT.get(category or "", "outros")


def _out_cat(out: StockOutput) -> str:
    cat = out.input_catalog
    text = f"{getattr(cat, 'name', '')} {getattr(cat, 'category', '')}".lower() if cat is not None else ""
    if breeding.is_semen(text) or "hormôn" in text or "implante" in text:
        return "reproducao"
    if any(k in text for k in ("nutri", "sal ", "sal mineral", "ração", "racao", "proteinado", "silagem", "milho")):
        return "nutricao"
    if any(k in text for k in ("vacina", "vermíf", "veterin", "remédio", "antibiót")):
        return "sanidade"
    return "outros"


# ---------------------------------------------------------------- de onde vem cada real
def _animals(db: Session, farm: Farm) -> list[LivestockAnimal]:
    return db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id).all()


def _sale_lot(db: Session, farm: Farm) -> dict[int, int | None]:
    rows = (db.query(LivestockSaleItem.animal_id, LivestockSaleItem.lot_id).join(LivestockSale, LivestockSale.id == LivestockSaleItem.sale_id)
            .filter(LivestockSale.farm_id == farm.id).all())
    return {a: l for a, l in rows}


def items(db: Session, farm: Farm, start: date, end: date, animals=None) -> list[dict]:
    """Cada gasto do gado no período: data, categoria, lote, animal (quando é de um animal) e valor."""
    animals = animals if animals is not None else _animals(db, farm)
    by_id = {a.id: a for a in animals}
    sold_lot = _sale_lot(db, farm)
    lot_of = lambda a: a.lot_id or sold_lot.get(a.id)  # noqa: E731
    out: list[dict] = []
    # compra
    buys = {p.id: p for p in db.query(LivestockPurchase).filter(LivestockPurchase.farm_id == farm.id,
                                                                 LivestockPurchase.arrival_date.between(start, end))}
    for a in animals:
        p = buys.get(a.purchase_id)
        if p is not None and a.entry_cost:
            out.append({"date": p.arrival_date, "cat": "compra", "lot_id": lot_of(a) or p.lot_id, "animal_id": a.id, "amount": float(a.entry_cost),
                        "label": "Compra de gado", "ref": f"p{p.id}"})
    # sanidade
    for ap in db.query(LivestockApplication).filter(LivestockApplication.farm_id == farm.id, LivestockApplication.applied_date.between(start, end),
                                                    LivestockApplication.cost.isnot(None)):
        a = by_id.get(ap.animal_id)
        out.append({"date": ap.applied_date, "cat": "sanidade", "lot_id": ap.lot_id or (lot_of(a) if a else None), "animal_id": ap.animal_id,
                    "amount": float(ap.cost), "label": ap.product_name or "Aplicação", "ref": f"s{ap.session_id or 'x' + str(ap.id)}"})
    # sêmen das inseminações do curral: o custo da baixa dividido entre as inseminadas daquela sessão
    ses = [s.id for s in db.query(LivestockSession.id).filter(LivestockSession.farm_id == farm.id, LivestockSession.session_date.between(start, end))]
    if ses:
        ia = defaultdict(list)
        for e in db.query(LivestockBreedingEvent).filter(LivestockBreedingEvent.session_id.in_(ses), LivestockBreedingEvent.kind == "inseminacao"):
            ia[e.session_id].append(e)
        for o in db.query(StockOutput).filter(StockOutput.reference_type == "livestock_session", StockOutput.reference_id.in_(ses)):
            if not breeding.is_semen(getattr(o.input_catalog, "name", "")) or not o.total_cost:
                continue
            evs = ia.get(o.reference_id) or []
            if not evs:
                out.append({"date": o.movement_date, "cat": "reproducao", "lot_id": None, "animal_id": None, "amount": float(o.total_cost),
                            "label": getattr(o.input_catalog, "name", "Sêmen"), "ref": f"o{o.id}"})
                continue
            each = float(o.total_cost) / len(evs)
            for e in evs:
                a = by_id.get(e.animal_id)
                out.append({"date": o.movement_date, "cat": "reproducao", "lot_id": lot_of(a) if a else None, "animal_id": e.animal_id,
                            "amount": each, "label": getattr(o.input_catalog, "name", "Sêmen"), "ref": f"o{o.id}"})
    # cocho: cada abastecimento é custo direto da Nutrição do lote
    for f in db.query(LivestockFeeding).filter(LivestockFeeding.farm_id == farm.id, LivestockFeeding.feed_date.between(start, end),
                                               LivestockFeeding.cost.isnot(None)):
        out.append({"date": f.feed_date, "cat": "nutricao", "lot_id": f.lot_id, "animal_id": None, "amount": float(f.cost),
                    "label": getattr(f.input_catalog, "name", "Cocho"), "ref": f"f{f.id}", "source": "Cocho", "heads": f.heads})
    # brincos oficiais (etapa 7): custo de cada brinco colocado vai para a Sanidade do lote
    for e in db.query(LivestockTagEvent).filter(LivestockTagEvent.farm_id == farm.id, LivestockTagEvent.event_date.between(start, end),
                                                LivestockTagEvent.cost.isnot(None), LivestockTagEvent.kind != "perdido"):
        a = by_id.get(e.animal_id)
        out.append({"date": e.event_date, "cat": "sanidade", "lot_id": e.lot_id or (lot_of(a) if a else None), "animal_id": e.animal_id,
                    "amount": float(e.cost), "label": "Brinco oficial", "ref": f"b{e.id}", "source": "Brinco oficial"})
    # rateios
    for sh in db.query(LivestockCostShare).filter(LivestockCostShare.farm_id == farm.id, LivestockCostShare.share_date.between(start, end),
                                                  LivestockCostShare.lot_id.isnot(None)):
        out.append({"date": sh.share_date, "cat": sh.category, "lot_id": sh.lot_id, "animal_id": None, "amount": float(sh.amount),
                    "label": "", "ref": f"t{sh.finance_transaction_id}" if sh.finance_transaction_id else f"o{sh.stock_output_id}",
                    "share": sh, "heads": sh.heads})
    _label_shares(db, out)
    for it in out:
        if it["cat"] == "compra":
            it["label"] = "Compra de gado"
    return out


def _label_shares(db: Session, rows: list[dict]) -> None:
    tx_ids = {r["share"].finance_transaction_id for r in rows if r.get("share") is not None and r["share"].finance_transaction_id}
    out_ids = {r["share"].stock_output_id for r in rows if r.get("share") is not None and r["share"].stock_output_id}
    txs = {t.id: t for t in db.query(FinanceTransaction).filter(FinanceTransaction.id.in_(tx_ids))} if tx_ids else {}
    outs = {o.id: o for o in db.query(StockOutput).filter(StockOutput.id.in_(out_ids))} if out_ids else {}
    for r in rows:
        sh = r.get("share")
        if sh is None:
            continue
        if sh.finance_transaction_id in txs:
            t = txs[sh.finance_transaction_id]
            r["label"] = t.product_service or t.category
            r["source"] = f"Financeiro · {t.category}"
        elif sh.stock_output_id in outs:
            o = outs[sh.stock_output_id]
            r["label"] = getattr(o.input_catalog, "name", "Saída do estoque")
            r["source"] = "Estoque · saída para o gado"
        r["method"] = SHARE_METHODS.get(sh.method, ("",))[0].lower()


# ---------------------------------------------------------------- despesas sem lote (para ratear)
def _purchase_tx_ids(db: Session, farm: Farm) -> set[int]:
    ids = set()
    for p in db.query(LivestockPurchase).filter(LivestockPurchase.farm_id == farm.id):
        ids.update(i for i in (p.finance_transaction_id, p.freight_transaction_id) if i)
    return ids


def pending(db: Session, farm: Farm, start: date, end: date) -> list[dict]:
    """Despesas pagas no Financeiro (sem setor da lavoura) e saídas do estoque para o gado, ainda sem lote."""
    done_tx = {i for (i,) in db.query(LivestockCostShare.finance_transaction_id).filter(LivestockCostShare.farm_id == farm.id,
                                                                                     LivestockCostShare.finance_transaction_id.isnot(None))}
    done_out = {i for (i,) in db.query(LivestockCostShare.stock_output_id).filter(LivestockCostShare.farm_id == farm.id,
                                                                               LivestockCostShare.stock_output_id.isnot(None))}
    skip = _purchase_tx_ids(db, farm) | done_tx
    out = []
    q = (db.query(FinanceTransaction).filter(FinanceTransaction.farm_id == farm.id, FinanceTransaction.operation_type == "despesa",
                                             FinanceTransaction.is_reversed.is_(False), FinanceTransaction.plot_id.is_(None),
                                             FinanceTransaction.launch_date.between(start, end))
         .order_by(FinanceTransaction.launch_date.desc()))
    for t in q:
        if t.id in skip or t.category in NOT_CATTLE or (t.source or "").startswith("livestock"):
            continue
        out.append({"key": f"t{t.id}", "kind": "tx", "id": t.id, "date": t.launch_date, "day": herd.fmt_day(t.launch_date, False),
                    "name": t.product_service or t.category, "sub": f"Financeiro · {herd.fmt_day(t.launch_date, False)} · {t.category}",
                    "amount": float(t.amount), "amount_text": money(float(t.amount), True), "cat": _fin_cat(t.category)})
    for o in (db.query(StockOutput).filter(StockOutput.farm_id == farm.id, StockOutput.origin == "pecuaria", StockOutput.reference_type.is_(None),
                                           StockOutput.movement_date.between(start, end)).order_by(StockOutput.movement_date.desc())):
        if o.id in done_out or not o.total_cost:
            continue
        name = getattr(o.input_catalog, "name", "Saída do estoque")
        out.append({"key": f"o{o.id}", "kind": "out", "id": o.id, "date": o.movement_date, "day": herd.fmt_day(o.movement_date, False), "name": name,
                    "sub": f"Estoque · {herd.fmt_day(o.movement_date, False)} · {herd.fmt_num(float(o.quantity), 2)} {o.unit}",
                    "amount": float(o.total_cost), "amount_text": money(float(o.total_cost), True), "cat": _out_cat(o)})
    out.sort(key=lambda r: r["date"], reverse=True)
    for r in out:
        r["date"] = r["date"].isoformat()
    return out


# ---------------------------------------------------------------- arrobas ganhas
def gains(db: Session, farm: Farm, start: date, end: date, animals=None) -> dict[int, dict]:
    """Por animal: kg ganhos dentro do período e dias pesados (para o ganho por dia). Nascidos no período partem de 30 kg."""
    animals = animals if animals is not None else _animals(db, farm)
    pts: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for w in db.query(LivestockWeighing).filter(LivestockWeighing.farm_id == farm.id, LivestockWeighing.weigh_date <= end):
        pts[w.animal_id].append((w.weigh_date, float(w.weight_kg)))
    for aid, day, kg in (db.query(LivestockSaleItem.animal_id, LivestockSale.sale_date, LivestockSaleItem.live_kg)
                         .join(LivestockSale, LivestockSale.id == LivestockSaleItem.sale_id)
                         .filter(LivestockSale.farm_id == farm.id, LivestockSale.sale_date <= end, LivestockSaleItem.live_kg.isnot(None))):
        pts[aid].append((day, float(kg)))
    out = {}
    for a in animals:
        p = sorted(pts.get(a.id, []))
        if a.birth_date and start <= a.birth_date <= end and a.origin == "nascido":
            p = [(a.birth_date, breeding.BIRTH_KG)] + [x for x in p if x[0] >= a.birth_date]
        kg = 0.0
        days = 0
        for (d1, w1), (d2, w2) in zip(p, p[1:]):
            lo, hi = max(d1, start), min(d2, end)
            if hi <= lo or d2 <= d1:
                continue
            frac = (hi - lo).days / (d2 - d1).days
            kg += (w2 - w1) * frac
            days += (hi - lo).days
        if days:
            out[a.id] = {"kg": kg, "days": days}
    return out


def monthly_gain(db: Session, farm: Farm, start: date, end: date) -> dict[tuple[int, int], float]:
    pts: dict[int, list[tuple[date, float]]] = defaultdict(list)
    for w in db.query(LivestockWeighing).filter(LivestockWeighing.farm_id == farm.id, LivestockWeighing.weigh_date <= end):
        pts[w.animal_id].append((w.weigh_date, float(w.weight_kg)))
    out: dict[tuple[int, int], float] = defaultdict(float)
    for p in pts.values():
        p.sort()
        for (d1, w1), (d2, w2) in zip(p, p[1:]):
            if d2 <= d1:
                continue
            per_day = (w2 - w1) / (d2 - d1).days
            d = max(d1, start)
            while d < min(d2, end + timedelta(days=1)):
                nxt = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
                stop = min(nxt, d2, end + timedelta(days=1))
                out[(d.year, d.month)] += per_day * (stop - d).days
                d = stop
    return out


# ---------------------------------------------------------------- vendas
def _sale_price_at(s: LivestockSale, its: list[LivestockSaleItem]) -> tuple[float, float] | None:
    """(arrobas de carcaça, valor bruto) para o preço médio da @."""
    if s.price_mode == "arroba":
        at = sum(float(i.carcass_kg) for i in its if i.carcass_kg) / CARCASS_AT
        if not at:
            at = float(s.gross) / float(s.price) if float(s.price) else 0
        return (at, float(s.gross)) if at else None
    carcass = sum(float(i.carcass_kg) for i in its if i.carcass_kg)
    live = sum(float(i.live_kg) for i in its if i.live_kg)
    at = carcass / CARCASS_AT if carcass else live * YIELD / CARCASS_AT
    return (at, float(s.gross)) if at else None


def sale_results(db: Session, farm: Farm, start: date, end: date) -> list[dict]:
    sales = (db.query(LivestockSale).filter(LivestockSale.farm_id == farm.id, LivestockSale.sale_date.between(start, end))
             .order_by(LivestockSale.sale_date.desc()).all())
    if not sales:
        return []
    animals = _animals(db, farm)
    by_id = {a.id: a for a in animals}
    life = items(db, farm, date(1900, 1, 1), end, animals)
    direct = defaultdict(lambda: defaultdict(float))
    share_rows = [r for r in life if r.get("heads") and not r["animal_id"]]  # rateios e cocho: por cabeça do lote
    for r in life:
        if r["animal_id"]:
            direct[r["animal_id"]][r["cat"]] += r["amount"]
    arrival = {p.id: p.arrival_date for p in db.query(LivestockPurchase).filter(LivestockPurchase.farm_id == farm.id)}

    def came(a):
        if a is None:
            return None
        return arrival.get(a.purchase_id) or a.birth_date

    out = []
    for s in sales:
        its = db.query(LivestockSaleItem).filter(LivestockSaleItem.sale_id == s.id).all()
        cost = defaultdict(float)
        lots = set()
        for i in its:
            a = by_id.get(i.animal_id)
            for k, v in direct[i.animal_id].items():
                cost[k] += v
            lots.add(i.lot_id)
            since = came(a) or date(1900, 1, 1)
            for r in share_rows:
                if r["lot_id"] == i.lot_id and since <= r["date"] <= s.sale_date and r.get("heads"):
                    cost[r["cat"]] += r["amount"] / r["heads"]
        heads = len(its) or 1
        no_cost = sum(1 for i in its if by_id.get(i.animal_id) is not None and not by_id[i.animal_id].entry_cost and by_id[i.animal_id].origin != "nascido")
        received = float(s.net if s.status == "fechada" else s.estimated_net)
        funrural = float(s.gross) - received if s.status == "fechada" else float(s.gross) * float(s.funrural_pct or 0) / 100
        total = sum(cost.values())
        margin = float(s.gross) - funrural - total
        price = _sale_price_at(s, its)
        lot_names = {l.id: l.name for l in db.query(LivestockLot).filter(LivestockLot.id.in_([x for x in lots if x]))} if lots else {}
        lots_text = ", ".join(sorted(set(lot_names.values()))) or "—"
        purpose = {"abate": "Abate", "recria": "Recria", "descarte": "Descarte"}.get(getattr(s, "purpose", "") or "", "Venda")
        days = [(s.sale_date - came(by_id.get(i.animal_id))).days for i in its if came(by_id.get(i.animal_id))]
        breakdown = [{"label": CATS[k][0] if k != "compra" else "Compra com frete e GTA", "value": money(v), "cat": k}
                     for k, v in sorted(cost.items(), key=lambda kv: -kv[1]) if v >= 0.5]
        out.append({
            "id": s.id, "date": herd.fmt_day(s.sale_date), "day": herd.fmt_day(s.sale_date, False), "heads": len(its),
            "title": f"{purpose} · {len(its)} {'cabeça' if len(its) == 1 else 'cabeças'}" + (f" da {lots_text}" if len(lot_names) == 1 else ""),
            "buyer": getattr(s, "buyer_name", "") or "—", "lots": lots_text, "status": s.status,
            "sub": f"{getattr(s, 'buyer_name', '') or 'Comprador'} · {herd.fmt_day(s.sale_date, False)}"
                   + (f" · {herd.fmt_num(price[0], 0)} @ a {money(float(s.price))}" if price and s.price_mode == "arroba" else ""),
            "gross": money(float(s.gross)), "funrural": money(-funrural), "cost": money(-total), "cost_value": total,
            "margin": margin, "margin_text": money(margin), "per_head": money(margin / heads), "per_head_value": margin / heads,
            "pct": f"{round(margin / total * 100)}%" if total and not no_cost else "—", "breakdown": breakdown,
            "no_cost": (f"{no_cost} {'animal já estava' if no_cost == 1 else 'animais já estavam'} na fazenda sem valor de compra: "
                        "a sobra conta só o que eles gastaram desde então.") if no_cost else "",
            "received_sub": (f"{herd.fmt_num(price[0], 0)} @ × {money(float(s.price))}" if price and s.price_mode == "arroba" else f"{len(its)} cabeças")
                            + (" · esperando o romaneio" if s.status != "fechada" else ""),
            "at_cost": money(total / price[0]) if price and price[0] else "—", "at_price": money(price[1] / price[0]) if price and price[0] else "—",
            "days": f"{round(sum(days) / len(days))} dias no rebanho" if days and any(days) else "",
            "tone": "ok" if margin >= 0 else "late",
        })
    return out


def avg_price(db: Session, farm: Farm, start: date, end: date) -> float | None:
    at = val = 0.0
    for s in db.query(LivestockSale).filter(LivestockSale.farm_id == farm.id, LivestockSale.sale_date.between(start, end)):
        its = db.query(LivestockSaleItem).filter(LivestockSaleItem.sale_id == s.id).all()
        p = _sale_price_at(s, its)
        if p:
            at += p[0]
            val += p[1]
    return val / at if at else None


# ---------------------------------------------------------------- painel
def _lot_kind(lot_animals, today: date) -> str:
    cats = [herd.category(a, today) for a in lot_animals]
    if not cats:
        return "vazio"
    if cats.count("touro") * 2 >= len(cats):
        return "touro"
    if cats.count("vaca") * 2 >= len(cats):
        return "cria"
    return "engorda"


def overview(db: Session, farm: Farm, today: date, key: str | None = None) -> dict:
    key, start, end = period(key, today)
    animals = _animals(db, farm)
    by_id = {a.id: a for a in animals}
    rows = items(db, farm, start, end, animals)
    gain = gains(db, farm, start, end, animals)
    sold_lot = _sale_lot(db, farm)
    active = [a for a in animals if a.status == "ativo"]
    lots = {l.id: l for l in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id)}
    pastures = {p.id: p for p in db.query(LivestockPasture).filter(LivestockPasture.farm_id == farm.id)}
    kg_now = herd.last_weights(db, farm.id)
    months = _months(start, end)
    price = avg_price(db, farm, start, end)

    per_lot = defaultdict(lambda: {"cost": 0.0, "buy": 0.0, "cats": defaultdict(float), "kg": 0.0, "days": 0})
    for r in rows:
        per_lot[r["lot_id"]]["cost"] += r["amount"]
        per_lot[r["lot_id"]]["cats"][r["cat"]] += r["amount"]
        if r["cat"] == "compra":
            per_lot[r["lot_id"]]["buy"] += r["amount"]
    for aid, g in gain.items():
        a = by_id[aid]
        lid = a.lot_id or sold_lot.get(aid)
        per_lot[lid]["kg"] += g["kg"]
        per_lot[lid]["days"] += g["days"]
    births = defaultdict(int)
    for a in animals:
        if a.mother_id and a.birth_date and start <= a.birth_date <= end and a.mother_id in by_id:
            births[by_id[a.mother_id].lot_id] += 1

    lot_rows = []
    for lid, l in sorted(lots.items(), key=lambda kv: kv[1].name):
        here = [a for a in active if a.lot_id == lid]
        d = per_lot.get(lid)
        if not here and not d:
            continue
        d = d or per_lot[lid]
        kind = _lot_kind(here, today)
        at = d["kg"] / KG_PER_AT
        run = d["cost"] - d["buy"]
        heads = len(here)
        gmd = d["kg"] / d["days"] if d["days"] else None
        row = {"id": lid, "name": l.name, "heads": heads, "kind": kind,
               "sub": f"{pastures[l.pasture_id].name + ' · ' if l.pasture_id in pastures else ''}{heads} {'cabeça' if heads == 1 else 'cabeças'}",
               "at": round(at), "at_text": f"{herd.fmt_int(round(at))} @" if at >= 1 and kind not in ("cria", "touro") else ("cria" if kind == "cria" else "—"),
               "cost": d["cost"], "cost_text": money(d["cost"]), "gmd": gmd, "gmd_text": f"{herd.fmt_num(gmd, 2)} kg" if gmd is not None else "—",
               "unit": None, "unit_text": "—", "unit_sub": "", "tone": ""}
        if kind == "cria":
            n = births.get(lid, 0)
            if n:
                row.update(unit=run / n, unit_text=money(run / n), unit_sub="por bezerro nascido", tone="warn")
            else:
                row.update(unit_sub="sem bezerro no período")
        elif kind == "touro":
            row.update(unit_sub="vai para os bezerros")
        elif at >= 1:
            u = run / at
            row.update(unit=u, unit_text=money(u))
            if price:
                row.update(unit_sub=f"sobra {money(price - u)}/@" if price >= u else f"falta {money(u - price)}/@", tone="good" if price >= u else "bad")
        row["per_head_month"] = money(d["cost"] / max(heads, 1) / months) if heads else "—"
        row["cats"] = [{"key": k, "label": CATS[k][0], "sub": CATS[k][1], "color": CATS[k][4], "value": v, "value_text": money(v),
                        "pct": round(v / d["cost"] * 100) if d["cost"] else 0} for k, v in sorted(d["cats"].items(), key=lambda kv: -kv[1]) if v >= 0.5]
        avg = [kg_now[a.id][1] for a in here if a.id in kg_now]
        row["avg_kg"] = f"{herd.fmt_int(round(sum(avg) / len(avg)))} kg em média" if avg else "sem peso"
        row["forecast"] = None
        if l.target_weight_kg and price and here and kind == "engorda":
            tgt = float(l.target_weight_kg)
            at_head = tgt * YIELD / CARCASS_AT
            cost_head = d["cost"] / heads
            row["forecast"] = {"title": f"Sobra prevista de {money(at_head * price - cost_head)} por cabeça" if at_head * price >= cost_head
                               else f"Falta {money(cost_head - at_head * price)} por cabeça",
                               "sub": f"no ponto de abate ({herd.fmt_int(tgt)} kg) · {herd.fmt_num(at_head, 1)} @ cada · a {money(price)}/@ (média das suas vendas)",
                               "good": at_head * price >= cost_head}
        lot_rows.append(row)
    nolot = per_lot.get(None)
    pend = pending(db, farm, start, end)
    total = sum(r["amount"] for r in rows)
    buy = sum(r["amount"] for r in rows if r["cat"] == "compra")
    kg_total = sum(g["kg"] for g in gain.values())
    at_total = kg_total / KG_PER_AT
    unit = (total - buy) / at_total if at_total >= 1 else None
    sales = sale_results(db, farm, start, end)
    res = sum(s["margin"] for s in sales)
    cost_sold = sum(s["cost_value"] for s in sales)

    cats = defaultdict(float)
    for r in rows:
        cats[r["cat"]] += r["amount"]
    origin = [{"key": k, "label": v[0], "sub": v[1], "icon": v[2], "tone": v[3], "color": v[4], "value": cats.get(k, 0.0), "value_text": money(cats.get(k, 0.0)),
               "pct": f"{herd.fmt_num(cats.get(k, 0) / total * 100, 0)}%" if total else "0%", "bar": round(cats.get(k, 0) / max(cats.values()) * 100) if cats else 0}
              for k, v in CATS.items() if cats.get(k)]
    origin.sort(key=lambda o: -o["value"])
    groups = _group(rows, lots)

    return {
        "period": key, "periods": [{"key": k, "label": v} for k, v in PERIODS.items()], "period_label": PERIODS[key],
        "range": f"{herd.fmt_day(start)} a {herd.fmt_day(end)}",
        "band": {"unit": money(unit) if unit is not None else "—", "price": money(price) if price else "—",
                 "gap": (f"+ {money(price - unit)}/@" if price >= unit else f"− {money(unit - price)}/@") if unit is not None and price else "",
                 "good": bool(unit is not None and price and price >= unit),
                 "title": f"Cada arroba produzida custou {money(unit)}" if unit is not None else "Ainda não dá para calcular o custo da arroba",
                 "sub": (f"e você vendeu a {money(price)} em média · {'sobra' if price >= unit else 'falta'} {money(abs(price - unit))} por arroba" if price
                         else "sem venda com arroba no período para comparar") if unit is not None
                 else "Pese os lotes no curral: o custo da arroba sai do ganho de peso entre duas pesagens."},
        "summary": {"total": short_money(total), "per_head": f"{money(total / max(len(active), 1) / months)} por cabeça/mês" if active else "sem animais",
                    "at": f"{herd.fmt_int(round(at_total))} @", "at_sub": f"ganho de peso de {herd.fmt_int(len(gain))} cabeças" if gain else "sem pesagens no período",
                    "unit": money(unit) if unit is not None else "—", "result": short_money(res) if sales else "—",
                    "result_sub": (f"{len(sales)} {'venda' if len(sales) == 1 else 'vendas'} · sobra de {round(res / cost_sold * 100)}%" if cost_sold else f"{len(sales)} vendas")
                    if sales else "nenhuma venda no período", "result_good": res >= 0},
        "lots": lot_rows, "nolot": {"value": nolot["cost"] if nolot else 0, "text": money(nolot["cost"]) if nolot else ""},
        "pending": pend, "pending_total": money(sum(p["amount"] for p in pend)), "pending_count": len(pend),
        "origin": origin, "total_text": money(total), "groups": groups, "sales": sales,
        "share_lots": share_targets(db, farm, today), "methods": [{"key": k, "label": v[0], "sub": v[1]} for k, v in SHARE_METHODS.items()],
        "cats": [{"key": k, "label": v[0]} for k, v in CATS.items() if k != "compra"],
    }


def _group(rows: list[dict], lots: dict) -> dict:
    """Lançamentos por categoria e por lote, agrupados (uma linha por compra, manejo ou despesa rateada)."""
    g: dict[tuple, dict] = {}
    for r in rows:
        k = (r["cat"], r["lot_id"], r["ref"], r["label"])
        x = g.get(k)
        if x is None:
            x = g[k] = {"cat": r["cat"], "lot_id": r["lot_id"], "date": r["date"], "label": r["label"], "amount": 0.0, "n": 0,
                        "source": r.get("source") or {"compra": "Compra de gado", "sanidade": "Aplicação no curral ou na sanidade",
                                                       "reproducao": "Inseminação no curral"}.get(r["cat"], ""),
                        "method": r.get("method", ""), "ref": r["ref"]}
        x["amount"] += r["amount"]
        x["n"] += 1 if r["animal_id"] else 0
    out = defaultdict(list)
    for x in sorted(g.values(), key=lambda x: x["date"], reverse=True):
        lot = lots[x["lot_id"]].name if x["lot_id"] in lots else "sem lote"
        sub = x["source"] + (f" · {x['n']} {'animal' if x['n'] == 1 else 'animais'}" if x["n"] else "") + f" · {lot}" + (f" · {x['method']}" if x["method"] else "")
        line = {"day": herd.fmt_day(x["date"], False), "label": x["label"], "sub": sub, "value": money(x["amount"]), "ref": x["ref"],
                "undo": x["ref"] if x["ref"][0] in "to" and x["method"] else ""}
        out[f"c:{x['cat']}"].append(line)
        out[f"l:{x['lot_id']}"].append(line)
    return {k: v[:60] for k, v in out.items()}


# ---------------------------------------------------------------- rateio
def share_targets(db: Session, farm: Farm, today: date) -> list[dict]:
    active = herd._active(db, farm)
    kg = herd.last_weights(db, farm.id)
    pastures = {p.id: p for p in db.query(LivestockPasture).filter(LivestockPasture.farm_id == farm.id)}
    out = []
    for l in herd._lots(db, farm):
        here = [a for a in active if a.lot_id == l.id]
        if not here:
            continue
        pz = pastures.get(l.pasture_id)
        out.append({"id": l.id, "name": l.name, "heads": len(here), "ua": round(sum(herd.ua_of(a, today, kg) for a in here), 1),
                    "area": float(pz.area_ha or 0) if pz else 0.0, "pasture": pz.name if pz else ""})
    return out


def _split(total: float, weights: list[float]) -> list[float]:
    cents = round(total * 100)
    s = sum(weights)
    if s <= 0:
        raise HerdError("Não dá para dividir: os lotes escolhidos estão sem animais, sem UA ou sem área.")
    parts = [int(cents * w / s) for w in weights]
    parts[-1] += cents - sum(parts)
    return [p / 100 for p in parts]


def share(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date, *, confirm: bool) -> dict:
    keys = [str(k) for k in (payload.get("keys") or [])]
    if not keys:
        raise HerdError("Marque as despesas que são do gado.")
    _, start, end = period("12m", today)
    avail = {p["key"]: p for p in pending(db, farm, date(1900, 1, 1), today)}
    chosen = [avail[k] for k in keys if k in avail]
    if len(chosen) != len(keys):
        raise HerdError("Alguma despesa já foi rateada ou não é desta fazenda. Feche a janela e abra de novo.")
    if payload.get("dismiss"):
        if confirm:
            for p in chosen:
                db.add(LivestockCostShare(organization_id=farm.organization_id, farm_id=farm.id, finance_transaction_id=p["id"] if p["kind"] == "tx" else None,
                                          stock_output_id=p["id"] if p["kind"] == "out" else None, lot_id=None, category=p["cat"], method="fora",
                                          share_date=date.fromisoformat(p["date"]), amount=0, created_by_user_id=user_id,
                                          created_at=herd._now(), updated_at=herd._now()))
            db.flush()
        n = len(chosen)
        return {"message": f"{n} {'despesa marcada' if n == 1 else 'despesas marcadas'} como fora do gado."}
    method = payload.get("method") if payload.get("method") in SHARE_METHODS else "ua"
    try:
        pct = float(str(payload.get("cattle_pct") or "100").replace(",", "."))
    except ValueError:
        raise HerdError("Informe quanto da despesa é do gado, em %.")
    if not 0 < pct <= 100:
        raise HerdError("A parte do gado vai de 1% a 100%.")
    targets = share_targets(db, farm, today)
    only = {int(x) for x in (payload.get("lot_ids") or []) if str(x).isdigit()}
    if only:
        targets = [t for t in targets if t["id"] in only]
    if not targets:
        raise HerdError("Não há lote com animais para receber a despesa.")
    if method == "manual":
        man = payload.get("manual") or {}
        w = []
        for t in targets:
            try:
                w.append(float(str(man.get(str(t["id"]), "0") or "0").replace(",", ".")))
            except ValueError:
                raise HerdError(f"Porcentagem inválida no lote {t['name']}.")
        if abs(sum(w) - 100) > 0.05:
            raise HerdError(f"As porcentagens somam {herd.fmt_num(sum(w), 1)}%: precisam dar 100%.")
    else:
        w = [t["ua"] if method == "ua" else (t["heads"] if method == "cabeca" else t["area"]) for t in targets]
        if method == "area" and not sum(w):
            raise HerdError("Os pastos desses lotes estão sem área. Use outro jeito de dividir ou cadastre a área em Pastos.")
    total = round(sum(p["amount"] for p in chosen) * pct / 100, 2)
    by_lot = defaultdict(float)
    for p in chosen:
        for t, v in zip(targets, _split(round(p["amount"] * pct / 100, 2), w)):
            by_lot[t["id"]] += v
    s = sum(w)
    lines = [{"lot": t["name"], "sub": f"{t['heads']} cab · {herd.fmt_num(t['ua'], 1)} UA" + (f" · {herd.fmt_num(t['area'], 0)} ha" if method == "area" else ""),
              "pct": f"{herd.fmt_num(wi / s * 100, 0)}%", "value": money(by_lot[t["id"]], True)} for t, wi in zip(targets, w)]
    if confirm:
        for p in chosen:
            parts = _split(round(p["amount"] * pct / 100, 2), w)
            cat = payload.get("category") if payload.get("category") in CATS and payload.get("category") != "compra" else p["cat"]
            for t, v in zip(targets, parts):
                if not v:
                    continue
                db.add(LivestockCostShare(organization_id=farm.organization_id, farm_id=farm.id, finance_transaction_id=p["id"] if p["kind"] == "tx" else None,
                                          stock_output_id=p["id"] if p["kind"] == "out" else None, lot_id=t["id"], category=cat, method=method,
                                          share_date=date.fromisoformat(p["date"]), amount=v, heads=t["heads"], created_by_user_id=user_id,
                                          created_at=herd._now(), updated_at=herd._now()))
        db.flush()
    n = len(chosen)
    return {"lines": lines, "total": money(total, True), "count": n,
            "message": f"{money(total, True)} de {n} {'despesa' if n == 1 else 'despesas'} divididos entre {len(targets)} lotes."}


def undo(db: Session, farm: Farm, ref: str) -> dict:
    ref = str(ref or "")
    if len(ref) < 2 or ref[0] not in "to" or not ref[1:].isdigit():
        raise HerdError("Rateio não encontrado.")
    col = LivestockCostShare.finance_transaction_id if ref[0] == "t" else LivestockCostShare.stock_output_id
    q = db.query(LivestockCostShare).filter(LivestockCostShare.farm_id == farm.id, col == int(ref[1:]))
    if not q.count():
        raise HerdError("Rateio não encontrado.")
    q.delete(synchronize_session=False)
    return {"message": "Rateio desfeito: a despesa voltou para Sem lote."}


# ---------------------------------------------------------------- indicadores
def _base(db: Session, farm: Farm, start: date, end: date, animals) -> dict:
    """Números de um período para os indicadores (e para comparar com o período anterior)."""
    rows = items(db, farm, start, end, animals)
    gain = gains(db, farm, start, end, animals)
    total = sum(r["amount"] for r in rows)
    buy = sum(r["amount"] for r in rows if r["cat"] == "compra")
    kg = sum(g["kg"] for g in gain.values())
    days = sum(g["days"] for g in gain.values())
    present = [a for a in animals if (a.status == "ativo" or (a.exit_date and a.exit_date >= start)) and (not a.birth_date or a.birth_date <= end)]
    heads = len(present) or 1
    moves = db.query(LivestockMovement).filter(LivestockMovement.farm_id == farm.id, LivestockMovement.move_date.between(start, end)).all()
    deaths = sum(m.head_count or 0 for m in moves if m.kind == "morte")
    sold = sum(1 for a in animals if a.status == "vendido" and a.exit_date and start <= a.exit_date <= end)
    cows = [a for a in present if a.sex == "F" and herd.category(a, end) == "vaca"]
    births = sum(1 for a in animals if a.mother_id and a.birth_date and start <= a.birth_date <= end)
    calves = [a for a in present if a.birth_date and (end - a.birth_date).days <= 365]
    calf_deaths = sum(1 for a in animals if a.status == "morto" and a.exit_date and start <= a.exit_date <= end and a.birth_date
                      and (a.exit_date - a.birth_date).days <= 365)
    months = _months(start, end)
    return {"cost": total, "run": total - buy, "at": kg / KG_PER_AT, "gmd": kg / days if days else None, "heads": heads, "deaths": deaths,
            "sold": sold, "births": births, "cows": len(cows), "months": months, "price": avg_price(db, farm, start, end),
            "calves": len(calves), "calf_deaths": calf_deaths, "gain": gain}


def _trend(now, before, fmt, better: str, unit: str = "") -> tuple[str, str]:
    if now is None or before is None:
        return "—", "eq"
    d = now - before
    if abs(d) < 1e-9 or fmt(abs(d)) in ("0", "0,0", "0,00", "R$ 0"):
        return "▬ igual", "eq"
    good = (d > 0) == (better == "up")
    return f"{'▲' if d > 0 else '▼'} {fmt(abs(d))}{unit}", "up" if good else "dn"


def indicators(db: Session, farm: Farm, today: date, key: str | None = None, lot_id=None) -> dict:
    key, start, end = period(key, today)
    span = end - start
    p_end = start - timedelta(days=1)
    p_start = p_end - span
    animals = _animals(db, farm)
    lot = herd._opt_id(lot_id)
    lots = {l.id: l for l in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id)}
    sold_lot = _sale_lot(db, farm)
    if lot and lot in lots:
        animals = [a for a in animals if (a.lot_id or sold_lot.get(a.id)) == lot]
    else:
        lot = None
    now = _base(db, farm, start, end, animals)
    before = _base(db, farm, p_start, p_end, animals)
    if not before["cost"] and not before["gain"] and not before["sold"] and not before["births"] and not before["deaths"]:
        before = {k: None for k in before} | {"months": before["months"], "gain": {}, "cost": 0, "run": 0, "at": 0, "heads": 0, "cows": 0, "calves": 0}
    area = sum(float(p.area_ha or 0) for p in herd._pastures(db, farm))
    active = [a for a in animals if a.status == "ativo"]
    kg_now = herd.last_weights(db, farm.id)
    ua = sum(herd.ua_of(a, today, kg_now) for a in active)
    f1, f2 = (lambda v: herd.fmt_num(v, 1)), (lambda v: herd.fmt_num(v, 2))
    f0 = lambda v: herd.fmt_num(v, 0)  # noqa: E731
    pct = lambda a, b: a / b * 100 if b else None  # noqa: E731
    per_year = 12 / now["months"]

    def unit(b):
        return b["run"] / b["at"] if b["at"] >= 1 else None

    def head_month(b):
        return b["cost"] / b["heads"] / b["months"] if b["heads"] else None

    # reprodução (estação e partos): números da própria reprodução
    rep = breeding.overview(db, farm, today)["summary"] if not lot else {}
    calv = breeding.calving(db, farm, today)["summary"] if not lot else {}
    gaps = []
    by_mother = defaultdict(list)
    for a in _animals(db, farm):
        if a.mother_id and a.birth_date:
            by_mother[a.mother_id].append(a.birth_date)
    for ds in by_mother.values():
        ds.sort()
        gaps += [(b - a).days / 30.4 for a, b in zip(ds, ds[1:]) if (b - a).days > 250]
    nat = pct(now["births"] * per_year, now["cows"])
    nat_b = pct(before["births"] * 12 / before["months"], before["cows"]) if before["births"] is not None else None
    mort = pct(now["deaths"] * per_year, now["heads"])
    mort_b = pct(before["deaths"] * 12 / before["months"], before["heads"]) if before["deaths"] is not None else None
    desf = pct(now["sold"] * per_year, now["heads"])
    desf_b = pct(before["sold"] * 12 / before["months"], before["heads"]) if before["sold"] is not None else None
    ath = now["at"] * per_year / area if area else None
    ath_b = before["at"] * 12 / before["months"] / area if area and before["gmd"] is not None else None

    def card(k, label, value, unit_, ref, trend, explain, tip="", section=""):
        return {"key": k, "label": label, "value": value, "unit": unit_, "ref": ref, "trend": trend[0], "dir": trend[1],
                "explain": explain, "tip": tip, "section": section}

    g = now["gmd"]
    u = unit(now)
    sections = [
        ("scale", "Produção", [
            card("gmd", "Ganho por dia (GMD)", f2(g) if g is not None else "—", "kg" if g is not None else "", "bom acima de 0,60",
                 _trend(g, before["gmd"], f2, "up"),
                 "Quanto cada animal engorda por dia, em média. Vem das pesagens: (peso de agora − peso anterior) ÷ dias entre as duas. "
                 "É o que diz se o pasto e o sal estão dando resultado.",
                 "Na seca, ganho abaixo de 0,5 kg costuma pedir proteinado ou troca de pasto."),
            card("ath", "Arrobas por hectare", f1(ath) if ath is not None else "—", "@/ha/ano" if ath is not None else "", "média do Brasil ~5",
                 _trend(ath, ath_b, f1, "up"),
                 "Quantas arrobas de peso o gado ganhou por hectare de pasto, no ano. Junta o ganho por dia com a lotação.",
                 "Para subir: mais animais por hectare onde o pasto aguenta, ou mais ganho por dia." if area else "Cadastre a área dos pastos para ver este número."),
            card("lot", "Lotação", f1(ua / area) if area else "—", "UA/ha" if area else "", "1 UA = 450 kg de peso vivo", ("—", "eq"),
                 "Quantas unidades animais (450 kg) há por hectare de pasto hoje.", "Pasto bem cuidado de braquiária aguenta de 1,5 a 2 UA/ha nas águas."),
            card("desf", "Desfrute", f0(desf) if desf is not None else "—", "%", "vendidos ÷ rebanho, no ano", _trend(desf, desf_b, f0, "up", " pts"),
                 "Quanto do rebanho virou venda no ano. Mostra se a fazenda está produzindo animal para vender.", ""),
        ]),
        ("heart", "Reprodução", [
            card("prenhez", "Prenhez da estação", rep.get("rate", "—").rstrip("%") if rep.get("rate") not in (None, "—") else "—",
                 "%" if rep.get("rate") not in (None, "—") else "", "meta 80%", ("—", "eq"),
                 "Das fêmeas expostas na estação de monta (IATF ou touro), quantas emprenharam.", "Abaixo de 70%: confira o escore corporal e o touro."),
            card("nat", "Natalidade", f0(nat) if nat is not None else "—", "%", "bezerros ÷ vacas, no ano", _trend(nat, nat_b, f0, "up", " pts"),
                 "Quantos bezerros nasceram para cada 100 vacas no ano.", ""),
            card("ipp", "Intervalo entre partos", f1(sum(gaps) / len(gaps)) if gaps else "—", "meses" if gaps else "", "ideal 12", ("—", "eq"),
                 "Tempo médio entre um parto e o seguinte da mesma vaca. O ideal é um bezerro por vaca por ano.", ""),
            card("desm", "Peso à desmama", (calv.get("wean") or "—").replace(" kg", ""), "kg" if calv.get("wean") not in (None, "—") else "",
                 calv.get("wean_sub") or "aos 7 meses", ("—", "eq"),
                 "Peso médio dos bezerros na desmama. Mostra a qualidade da vaca (leite) e do touro.", ""),
        ]),
        ("coin", "Dinheiro", [
            card("custo_at", "Custo da @ produzida", money(u) if u is not None else "—", "", "sem a compra do gado", _trend(u, unit(before), money, "down"),
                 "O que o gado gastou no período (sem a compra dos animais) dividido pelas arrobas que ele ganhou. 30 kg de peso vivo = 1 @.",
                 "Rateie as despesas do Financeiro (salário, diesel, adubo) para o número ficar completo."),
            card("preco_at", "Preço médio da @", money(now["price"]) if now["price"] else "—", "", "das suas vendas", _trend(now["price"], before["price"], money, "up"),
                 "Preço médio da arroba nas suas vendas do período, pelo peso de carcaça.", ""),
            card("custo_cab", "Custo por cabeça", money(head_month(now)) if now["cost"] else "—", "/mês" if now["cost"] else "", "com a compra e o rateio",
                 _trend(head_month(now) if now["cost"] else None, head_month(before) if before["cost"] else None, money, "down"),
                 "Tudo o que o gado gastou no período, dividido pelos animais e pelos meses.", ""),
            card("mort", "Mortalidade", f1(mort) if mort is not None else "—", "%",
                 f"bezerros {f1(pct(now['calf_deaths'] * per_year, now['calves']) or 0)}%" if now["calves"] else "no ano", _trend(mort, mort_b, f1, "down", " pt"),
                 "Quantos animais morreram para cada 100 do rebanho, no ano.", "Acima de 2% vale olhar a causa de cada morte no histórico."),
        ]),
    ]
    # ganho por dia e custo da @ por lote, para o painel
    lot_gmd = []
    lot_ids = {(a.lot_id or sold_lot.get(a.id)) for a in animals}
    for lid in sorted((x for x in lot_ids if x in lots), key=lambda x: lots[x].name):
        ks = [now["gain"][a.id] for a in animals if (a.lot_id or sold_lot.get(a.id)) == lid and a.id in now["gain"]]
        d = sum(x["days"] for x in ks)
        if d:
            kind = _lot_kind([a for a in active if a.lot_id == lid], today)
            lot_gmd.append({"name": lots[lid].name, "value": sum(x["kg"] for x in ks) / d, "kind": kind})
    for x in lot_gmd:
        x["text"] = f"{f2(x['value'])} kg"
        x["pct"] = max(4, min(100, round(x["value"] * 100)))
        x["low"] = x["value"] < 0.5 and x["kind"] not in ("cria", "touro")
    # mês a mês: custo da @ produzida × preço da @ vendida
    mg = monthly_gain(db, farm, start, end) if not lot else {}
    cost_m = defaultdict(float)
    for r in items(db, farm, start, end, animals):
        if r["cat"] != "compra":
            cost_m[(r["date"].year, r["date"].month)] += r["amount"]
    price_m = {}
    for s in db.query(LivestockSale).filter(LivestockSale.farm_id == farm.id, LivestockSale.sale_date.between(start, end)):
        p = _sale_price_at(s, db.query(LivestockSaleItem).filter(LivestockSaleItem.sale_id == s.id).all())
        if p:
            k = (s.sale_date.year, s.sale_date.month)
            a0, v0 = price_m.get(k, (0, 0))
            price_m[k] = (a0 + p[0], v0 + p[1])
    chart = []
    d = date(start.year, start.month, 1)
    if (end.year - d.year) * 12 + end.month - d.month >= 12:
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    names = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
    while d <= end:
        k = (d.year, d.month)
        at = mg.get(k, 0) / KG_PER_AT
        c = cost_m.get(k, 0) / at if at >= 1 else None
        pr = price_m[k][1] / price_m[k][0] if k in price_m and price_m[k][0] else None
        chart.append({"m": names[d.month - 1], "cost": c, "price": pr, "cost_text": money(c) if c else "—", "price_text": money(pr) if pr else ""})
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    top = max([x["cost"] or 0 for x in chart] + [x["price"] or 0 for x in chart] + [1])
    for x in chart:
        x["ch"] = round((x["cost"] or 0) / top * 100)
        x["ph"] = round((x["price"] or 0) / top * 100)
    return {"period": key, "period_label": PERIODS[key], "periods": [{"key": k, "label": v} for k, v in PERIODS.items()],
            "lot": lot, "lot_choices": [{"id": l.id, "name": l.name} for l in sorted(lots.values(), key=lambda l: l.name) if l.is_active],
            "sections": [{"icon": i, "title": t, "cards": c} for i, t, c in sections], "lot_gmd": lot_gmd, "chart": chart,
            "range": f"{herd.fmt_day(start)} a {herd.fmt_day(end)}"}


def csv_rows(db: Session, farm: Farm, today: date, key: str | None = None) -> list[list[str]]:
    key, start, end = period(key, today)
    lots = {l.id: l.name for l in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id)}
    rows = [["Data", "Categoria", "Lote", "Descrição", "Valor (R$)"]]
    for r in sorted(items(db, farm, start, end), key=lambda r: r["date"]):
        rows.append([r["date"].strftime("%d/%m/%Y"), CATS[r["cat"]][0], lots.get(r["lot_id"], "Sem lote"), r["label"],
                     f"{r['amount']:.2f}".replace(".", ",")])
    return rows
