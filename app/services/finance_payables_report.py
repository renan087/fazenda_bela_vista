"""Relatórios de Contas a pagar e receber: os mesmos dados viram PDF, planilha e prévia na tela."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from io import BytesIO
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from reportlab.lib.colors import HexColor
from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.platypus import Spacer

from app.services.finance_payables import add_months
from app.services.pdf_kit import (
    PALETTE, PORTRAIT, ChartTitle, Col, DocumentInfo, GroupRow, Kpi, KpiRow, Meta, ProportionBar, StatusLabel, TotalRow,
    build_pdf, callout, cell, data_table, esc, fonts, keep, meta_strip, section, title_block,
)
from app.services.rural_financing_report import _safe, count_pdf_pages
from app.services.rural_financing_state import br_date as D
from app.services.rural_financing_state import br_money

MODELS = {
    "out": ("contas-a-pagar", "PAG"), "in": ("contas-a-receber", "REC"), "paid": ("pagas-e-recebidas", "QUI"),
    "lan": ("lancamentos", "LAN"), "cx": ("previsao-de-caixa", "CXA"), "acc": ("contas-bancarias", "CTA"),
    "fat": ("fatura-do-cartao", "FAT"), "car": ("cartoes-de-credito", "CAR"),
}
PERIODS = {"all": "Todo o período", "m0": "Este mês", "d90": "Últimos 90 dias", "n30": "Próximos 30 dias", "n90": "Próximos 90 dias"}
MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"]
BAR_COLORS = ["#294127", "#5C8A49", "#9BCB6B", "#D1A93B", "#8B978F"]
TONES = {"ok": "ok", "err": "danger", "am": "warn", "info": "info"}
PAGE_PX = 680


def r2(value: float) -> float:
    return round(value + 0.0, 2)


def R(value: float) -> str:
    return br_money(r2(value))


def _sum(values: Any) -> float:
    return r2(sum(values))


def plural(n: int, one: str, many: str = "") -> str:
    return f"{n} {one if n == 1 else many or one + 's'}"


def month_name(iso: str) -> str:
    return f"{MONTHS[int(iso[5:7]) - 1]} de {iso[:4]}"


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]


def _c(text: Any = "", sub: str = "", css: str = "") -> dict[str, Any]:
    return {"t": str(text), "s": sub, "c": css}


def _m(value: float | None, css: str = "r", sub: str = "") -> dict[str, Any]:
    return _c("", "", "r") if value is None else {"t": R(value), "s": sub, "c": css, "v": r2(value)}


def _day(iso: str, sub: str = "", css: str = "") -> dict[str, Any]:
    return {"t": D(iso), "s": sub, "c": css, "d": iso}


def account_name(state: dict[str, Any], account_id: int) -> str:
    return next((a["name"] for a in state["accs"] if a["id"] == account_id), "Conta a escolher")


def every(t: dict[str, Any]) -> str:
    return "Todo ano" if t.get("st") == 12 else "Todo mês"


def bills(state: dict[str, Any], kind: str, paid: bool) -> list[dict[str, Any]]:
    """Uma linha por parcela; compras no cartão viram uma fatura só."""
    out: list[dict[str, Any]] = []
    invoices: dict[Any, dict[str, Any]] = {}
    for t in state["tx"]:
        if t["kind"] != kind:
            continue
        for r in t["rows"]:
            if bool(r["paid"]) != paid:
                continue
            if t["card"]:
                key = (t["card"], r["due"], (r["paid"]["acc"], r["paid"]["date"]) if r["paid"] else 0)
                invoices.setdefault(key, {"card": t["card"], "due": r["due"], "paid": r["paid"], "l": []})["l"].append(r)
                continue
            if r.get("rest"):
                part = f"resto da parcela {r['n']}"
            elif t.get("rec"):
                part = every(t).lower()
            elif r["of"] > 1:
                part = f"{r['n']}ª de {r['of']}" if t.get("rep") else f"parcela {r['n']} de {r['of']}"
            else:
                part = t["cat"]
            out.append({
                "due": r["due"], "val": r["paid"]["val"] if r["paid"] else r["val"], "paid": r["paid"], "title": t["title"],
                "sub": ", ".join(x for x in (t["who"], part) if x), "src": t["src"] or "Lançado aqui",
                "via": account_name(state, r["paid"]["acc"] if r["paid"] else t["acc"]),
            })
    for x in invoices.values():
        card = next(c for c in state["cards"] if c["id"] == x["card"])
        out.append({
            "due": x["due"], "val": _sum(r["paid"]["val"] if r["paid"] else r["val"] for r in x["l"]), "paid": x["paid"],
            "title": "Fatura " + card["name"], "sub": plural(len(x["l"]), "compra"), "src": "Cartão de crédito",
            "via": account_name(state, x["paid"]["acc"] if x["paid"] else card["acc"]),
        })
    return sorted(out, key=lambda b: b["due"])


def invoices(state: dict[str, Any], card_id: int) -> list[dict[str, Any]]:
    by: dict[str, dict[str, Any]] = {}
    for t in state["tx"]:
        if t["card"] == card_id:
            for r in t["rows"]:
                by.setdefault(r["due"], {"due": r["due"], "l": []})["l"].append((t, r))
    for x in by.values():
        x["n_open"] = sum(1 for _, r in x["l"] if not r["paid"])
        x["tot"] = _sum(r["val"] for _, r in x["l"])
        x["left"] = _sum(r["val"] for _, r in x["l"] if not r["paid"])
    return [by[k] for k in sorted(by)]


def _clamp(iso: str, day: int) -> str:
    month = date.fromisoformat(iso[:8] + "01")
    last = (add_months(month, 1) - timedelta(days=1)).day
    return f"{iso[:8]}{min(day, last):02d}"


def closing_date(card: dict[str, Any], due: str) -> str:
    month = due[:8] + "01"
    same = _clamp(month, card["close"])
    return same if card["due"] > int(same[8:]) else _clamp(add_months(date.fromisoformat(month), -1).isoformat(), card["close"])


def _parts(by: dict[str, float]) -> list[dict[str, Any]]:
    items = sorted(by.items(), key=lambda x: -x[1])
    total = sum(by.values()) or 1
    if len(items) > 5:
        items = [*items[:4], ("Outras", _sum(v for _, v in items[4:]))]
    return [{"l": k, "v": R(v), "p": f"{round(v / total * 100)}%", "w": v, "k": BAR_COLORS[i]} for i, (k, v) in enumerate(items)]


def build_report(
    state: dict[str, Any], options: dict[str, str], *, farm_name: str, season_name: str, today: date,
    issued_at: datetime, issued_by: str,
) -> dict[str, Any]:
    model = options.get("m") if options.get("m") in MODELS else "out"
    period = options.get("p") if options.get("p") in PERIODS else "all"
    T = today.isoformat()
    shift = lambda n: (today + timedelta(days=n)).isoformat()  # noqa: E731
    ago = lambda iso: (date.fromisoformat(iso) - today).days  # noqa: E731
    past = model in {"paid", "lan", "acc"}
    start = {"m0": T[:8] + "01", "d90": shift(-90)}.get(period, "")
    end = {"n30": shift(30), "n90": shift(90), "m0": "" if past else _clamp(T, 31)}.get(period, "")
    inside = lambda iso: (not start or iso >= start) and (not end or iso <= end)  # noqa: E731
    rows: list[dict[str, Any]] = []
    doc: dict[str, Any] = {"model": model, "rows": rows, "notes": [], "bar": [], "barT": "", "kpis": [], "count": 0,
                           "code": f"{MODELS[model][1]}-{issued_at:%y%m%d-%H%M}", "farm": farm_name}
    grid = ""

    def sec(number: str, title: str) -> None:
        rows.append({"k": "sec", "h": 50, "g": "30px 1fr", "cells": [_c(number, "", "gn"), _c(title)]})

    def th(g: str, *heads: Any) -> None:
        nonlocal grid
        grid = g
        rows.append({"k": "th", "h": 28, "g": g, "cells": [_c(h[0], "", "r") if isinstance(h, tuple) else _c(h) for h in heads]})

    def row(*cells: dict[str, Any]) -> None:
        rows.append({"k": "", "h": 37, "g": grid, "cells": list(cells)})

    def group(title: str, sub: str, value: float, bad: bool = False) -> None:
        rows.append({"k": "gr", "h": 36, "g": "1fr 150px", "cells": [_c(f"{title}, {sub}", "", "rdx" if bad else ""), _m(value)]})

    def total(label: str, value: float) -> None:
        rows.append({"k": "to", "h": 34, "g": "1fr 160px", "cells": [_c(label), _m(value)]})

    def none(text: str) -> None:
        rows.append({"k": "no", "h": 37, "g": "1fr", "cells": [_c(text)]})

    def kpi(label: str, value: str, hint: str = "", tone: str = "") -> None:
        doc["kpis"].append({"l": label, "v": value, "h": hint, "t": f"dt {tone}" if tone else "", "tone": tone})

    def head(title: str, sub: str, *metas: tuple[str, ...]) -> None:
        doc.update(title=title, kind=title, eye=f"Financeiro · {title}", sub=sub, metas=[
            {"l": m[0], "v": m[1], "s": m[2] if len(m) > 2 else ""}
            for m in [("Propriedade", farm_name, season_name), *metas, ("Emissão", f"{issued_at:%d/%m/%Y, %H:%M}", f"por {issued_by}")]
        ])

    V = lambda items: _sum(b["val"] for b in items)  # noqa: E731
    per = ("Período", PERIODS[period])

    if model in {"out", "in"}:
        out = model == "out"
        word = "pagar" if out else "receber"
        items = [b for b in bills(state, model, False) if inside(b["due"])]
        late = [b for b in items if b["due"] < T]
        now = [b for b in items if b["due"] == T]
        later = [b for b in items if b["due"] > T]
        week = [b for b in items if T <= b["due"] <= shift(7)]
        head(f"Contas a {word}", "O que está em aberto, das atrasadas para as próximas.", per, ("Situação", "Em aberto"))
        doc["count"] = len(items)
        kpi(f"A {word}", R(V(items)), plural(len(items), "conta"))
        kpi("Atrasadas", R(V(late)), plural(len(late), "conta") if late else "nenhuma", "err" if late else "ok")
        kpi("Vencem hoje", R(V(now)), plural(len(now), "conta"), "am" if now else "")
        kpi("Próximos 7 dias", R(V(week)), plural(len(week), "conta") + " com hoje")
        if late:
            doc["notes"].append({"t": "err", "x": f"{plural(len(late), 'conta atrasada', 'contas atrasadas')} somando {R(V(late))}. A mais antiga venceu em {D(late[0]['due'])}, {late[0]['title']}."})
        if week:
            doc["notes"].append({"t": "am", "x": f"Até {D(shift(7))} {'saem' if out else 'entram'} {R(V(week))}."})
        sec("01", "Contas")
        th("92px 1fr 170px 110px 104px", "Vencimento", "Descrição", "Conta", ("Valor",), "Situação")
        for title, items_g, tone in (("Atrasadas", late, "err"), ("Vencem hoje", now, "am"), ("A vencer", later, "info")):
            if not items_g:
                continue
            group(title, plural(len(items_g), "conta"), V(items_g), tone == "err")
            for b in items_g:
                n = ago(b["due"])
                when = "há " + plural(-n, "dia") if n < 0 else "em " + plural(n, "dia") if n else "hoje"
                row(_day(b["due"], when, "rdx" if tone == "err" else ""), _c(b["title"], b["sub"]), _c(b["via"], b["src"], "mu"),
                    _m(b["val"], "r st"), _c({"err": "Atrasada", "am": "Vence hoje"}.get(tone, "Em aberto"), "", f"dt {tone}"))
        if items:
            total(f"Total a {word}", V(items))
    elif model == "paid":
        got = lambda k: sorted((b for b in bills(state, k, True) if inside(b["paid"]["date"])), key=lambda b: b["paid"]["date"], reverse=True)  # noqa: E731
        spent, earned = got("out"), got("in")
        result = r2(V(earned) - V(spent))
        head("Pagas e recebidas", "O que já saiu e já entrou, pela data do pagamento.", per, ("Situação", "Quitadas"))
        doc["count"] = len(spent) + len(earned)
        kpi("Recebidas", R(V(earned)), plural(len(earned), "conta"), "ok")
        kpi("Pagas", R(V(spent)), plural(len(spent), "conta"))
        kpi("Resultado", R(result), "saiu mais do que entrou" if result < 0 else "entrou mais do que saiu", "err" if result < 0 else "ok")
        kpi("Quitadas", str(doc["count"]), "no período")
        for number, title, items in (("01", "Recebidas", earned), ("02", "Pagas", spent)):
            sec(number, title)
            if not items:
                none("Nada neste período.")
                continue
            th("92px 1fr 170px 92px 110px", "Data", "Descrição", "Conta", "Vencimento", ("Valor",))
            for b in items:
                row(_day(b["paid"]["date"]), _c(b["title"], b["sub"]), _c(b["via"], b["src"], "mu"), _day(b["due"], "", "mu"), _m(b["val"], "r st"))
            total(f"Total, {title.lower()}", V(items))
        total("Resultado do período", result)
    elif model == "lan":
        value = lambda t: _sum(r["val"] for r in t["rows"])  # noqa: E731
        sign = lambda t: 1 if t["kind"] == "in" else -1  # noqa: E731
        items = sorted((t for t in state["tx"] if inside(t["date"]) and (period == "all" or t["date"] <= T)), key=lambda t: t["date"], reverse=True)
        ins, outs = [t for t in items if t["kind"] == "in"], [t for t in items if t["kind"] == "out"]
        a, b_ = _sum(map(value, ins)), _sum(map(value, outs))
        by: dict[str, float] = {}
        for t in outs:
            by[t["cat"]] = r2(by.get(t["cat"], 0) + value(t))
        head("Lançamentos", "Tudo que foi lançado, pago ou não, separado por mês.", per, ("Tipo", "Entradas e saídas"))
        doc.update(count=len(items), barT="Saídas por categoria", bar=_parts(by))
        kpi("Entradas", R(a), plural(len(ins), "lançamento"), "ok")
        kpi("Saídas", R(b_), plural(len(outs), "lançamento"))
        kpi("Resultado", R(a - b_), "saídas maiores" if a < b_ else "entradas maiores", "err" if a < b_ else "ok")
        kpi("Lançamentos", str(len(items)), "no período")
        sec("01", "Lançamentos")
        th("84px 1fr 170px 112px 116px", "Data", "Descrição", "Origem", "Situação", ("Valor",))
        month = ""
        for t in items:
            if t["date"][:7] != month:
                month = t["date"][:7]
                same = [x for x in items if x["date"][:7] == month]
                group(_cap(month_name(t["date"])), plural(len(same), "lançamento"), _sum(sign(x) * value(x) for x in same))
            done, n = sum(1 for r in t["rows"] if r["paid"]), len(t["rows"])
            bad = any(not r["paid"] and r["due"] < T for r in t["rows"])
            if t.get("rec") and not t["rec"]["end"] and not bad:
                status = every(t)
            elif done == n:
                status = "Recebido" if t["kind"] == "in" else "Pago"
            else:
                status = "Atrasado" if bad else f"{done} de {n} quitadas" if n > 1 else "Em aberto"
            row(_day(t["date"]), _c(t["title"], t["cat"]), _c(t["src"] or "Lançado aqui", t["who"], "mu"),
                _c(status, "", "dt " + ("ok" if done == n else "err" if bad else "info")), _m(sign(t) * value(t), "r st"))
        if items:
            total("Resultado", a - b_)
    elif model == "cx":
        flow = [(b, 1) for b in bills(state, "in", False)] + [(b, -1) for b in bills(state, "out", False)]
        moves = sorted(((max(b["due"], T), -d, b) for b, d in flow if not end or max(b["due"], T) <= end), key=lambda x: (x[0], x[1]))
        now = _sum(a["bal"] for a in state["accs"])
        balance, low, low_day, lines = now, now, T, []
        for on, neg, b in moves:
            balance = r2(balance - neg * b["val"])
            if balance < low:
                low, low_day = balance, on
            lines.append((on, -neg, b, balance))
        ins, outs = [b for _, n, b in moves if n < 0], [b for _, n, b in moves if n > 0]
        head("Previsão de caixa", "Como o saldo deve ficar com o que está para entrar e sair.", per, ("Contas somadas", plural(len(state["accs"]), "conta")))
        doc["count"] = len(moves)
        kpi("Saldo hoje", R(now), "todas as contas")
        kpi("Entra", R(V(ins)), plural(len(ins), "conta"), "ok")
        kpi("Sai", R(V(outs)), plural(len(outs), "conta"))
        kpi("Saldo previsto", R(balance), "no fim do período", "err" if balance < 0 else "")
        doc["notes"].append({"t": "err" if low < 0 else "info", "x": f"Menor saldo previsto: {R(low)}, em {D(low_day)}."})
        if any(b["due"] < T for _, _, b in moves):
            doc["notes"].append({"t": "am", "x": "As contas atrasadas entram na previsão como se fossem quitadas hoje."})
        sec("01", "Dia a dia")
        th("84px 1fr 112px 112px 120px", "Data", "Descrição", ("Entra",), ("Sai",), ("Saldo",))
        for on, d, b, after in lines:
            old = b["due"] < T
            row(_day(on, f"venceu {D(b['due'])[:5]}" if old else "", "rdx" if old else ""), _c(b["title"], b["sub"]),
                _m(b["val"] if d > 0 else None), _m(b["val"] if d < 0 else None), _m(after, "r st" + (" rdx" if after < 0 else "")))
        if lines:
            total("Saldo previsto", balance)
    elif model == "acc":
        moves = [(b, 1) for b in bills(state, "in", True)] + [(b, -1) for b in bills(state, "out", True)]
        chosen = [a for a in state["accs"] if str(a["id"]) == options.get("acc")] if options.get("acc") else state["accs"]
        if not chosen:
            raise ValueError("Conta não encontrada nesta fazenda.")
        sheets = []
        for a in chosen:
            own = sorted(((b, d) for b, d in moves if b["paid"]["acc"] == a["id"] and (not start or b["paid"]["date"] >= start)),
                         key=lambda x: (x[0]["paid"]["date"], -x[1]))
            i, o = _sum(b["val"] for b, d in own if d > 0), _sum(b["val"] for b, d in own if d < 0)
            sheets.append((a, own, i, o, r2(a["bal"] - i + o)))
        one = len(chosen) == 1
        detail = f"ag. {chosen[0]['ag']}, conta {chosen[0]['num']}" if one and chosen[0]["num"] else ""
        head("Contas bancárias", "Movimento da conta, com o saldo depois de cada lançamento." if one else "Saldo e movimento de cada conta da fazenda.",
             per, ("Conta", chosen[0]["name"] if one else "Todas", detail))
        doc["count"] = sum(len(s[1]) for s in sheets)
        kpi("Saldo anterior", R(_sum(s[4] for s in sheets)), f"antes de {D(start)}" if start else "antes do 1º movimento")
        kpi("Entrou", R(_sum(s[2] for s in sheets)), "no período", "ok")
        kpi("Saiu", R(_sum(s[3] for s in sheets)), "no período")
        kpi("Saldo hoje", R(_sum(a["bal"] for a in chosen)), D(T))
        if not one:
            sec("01", "Resumo")
            th("1fr 112px 112px 112px 116px", "Conta", ("Anterior",), ("Entrou",), ("Saiu",), ("Saldo hoje",))
            for a, _, i, o, before in sheets:
                row(_c(a["name"], f"ag. {a['ag']}, conta {a['num']}" if a["num"] else ""), _m(before), _m(i), _m(o), _m(a["bal"], "r st"))
            total("Total", _sum(a["bal"] for a in chosen))
        for index, (a, own, _, _, before) in enumerate(sheets):
            sec(f"{index + (1 if one else 2):02d}", a["name"])
            if not own:
                none(f"Sem movimento neste período. Saldo {R(a['bal'])}.")
                continue
            th("84px 1fr 112px 112px 120px", "Data", "Descrição", ("Entrou",), ("Saiu",), ("Saldo",))
            row(_day(start) if start else _c(), _c("Saldo anterior", "", "mu"), _c(), _c(), _m(before, "r st"))
            running = before
            for b, d in own:
                running = r2(running + d * b["val"])
                row(_day(b["paid"]["date"]), _c(b["title"], b["sub"]), _m(b["val"] if d > 0 else None), _m(b["val"] if d < 0 else None), _m(running, "r st"))
            total("Saldo hoje", running)
    elif model == "fat":
        card = next((c for c in state["cards"] if str(c["id"]) == options.get("card")), None)
        if options.get("card") and not card:
            raise ValueError("Cartão não encontrado nesta fazenda.")
        card = card or next(iter(state["cards"]), None)
        items = invoices(state, card["id"]) if card else []
        x = next((y for y in items if y["due"] == options.get("due")), None)
        x = x or next((y for y in items if y["left"] > 0), None) or (items[-1] if items else None)
        if not x:
            head("Fatura do cartão", "Este cartão ainda não tem compras.", ("Cartão", card["name"] if card else "Nenhum"))
            sec("01", "Compras")
            none("Nenhuma compra neste cartão.")
            return doc
        closes, used, n = closing_date(card, x["due"]), _sum(y["left"] for y in items), ago(x["due"])
        by = {}
        for t, r in x["l"]:
            by[t["cat"]] = r2(by.get(t["cat"], 0) + r["val"])
        payers = list(dict.fromkeys(account_name(state, r["paid"]["acc"]) for _, r in x["l"] if r["paid"]))
        head("Fatura do cartão", ", ".join(v for v in (card["name"], card["issuer"], card["brand"]) if v),
             ("Fechamento", D(closes), f"Vence em {D(x['due'])}"),
             ("Sai de", account_name(state, card["acc"])) if x["left"] else ("Saiu de", ", ".join(payers)))
        doc.update(title=f"Fatura de {month_name(x['due'])}", count=len(x["l"]), barT="Por categoria", bar=_parts(by))
        left_tone = "ok" if not x["left"] else "err" if n < 0 else "am" if n <= 7 else "info"
        left_hint = "nada em aberto" if not x["left"] else "atrasada há " + plural(-n, "dia") if n < 0 else "vence em " + plural(n, "dia") if n else "vence hoje"
        kpi("Total da fatura", R(x["tot"]), plural(len(x["l"]), "compra"))
        paid_day = max((r["paid"]["date"] for _, r in x["l"] if r["paid"]), default="")
        kpi("Já pago", R(x["tot"] - x["left"]), "até agora" if x["left"] else f"paga em {D(paid_day)}", "" if x["left"] else "ok")
        kpi("Falta pagar", R(x["left"]), left_hint, left_tone)
        kpi("Limite disponível", R(max(0, card["limit"] - used)) if card["limit"] else "Não informado", f"de {R(card['limit'])}" if card["limit"] else "")
        if x["left"] and n < 0:
            doc["notes"].append({"t": "err", "x": "Fatura atrasada. Confira juros e multa com o banco antes de pagar."})
        elif x["left"] and T <= closes:
            doc["notes"].append({"t": "info", "x": f"Fatura ainda aberta: compras até {D(closes)} entram nela."})
        sec("01", "Compras")
        th("84px 1fr 200px 70px 110px", "Compra", "Descrição", "Categoria", "Parcela", ("Valor",))
        for t, r in sorted(x["l"], key=lambda y: y[0]["date"]):
            part = every(t) if t.get("rec") else f"{r['n']} de {r['of']}" if r["of"] > 1 else "À vista"
            row(_day(t["date"]), _c(t["title"], t["who"]), _c(t["cat"], t["src"] or "Lançado aqui", "mu"), _c(part, "", "mu"), _m(r["val"], "r st"))
        total("Total da fatura", x["tot"])
        following = [y for y in items if y["due"] > x["due"]][:6]
        if following:
            sec("02", "Próximas faturas, já lançadas")
            th("1fr 120px 120px 130px", "Fatura", "Vencimento", "Compras", ("Valor até agora",))
            for y in following:
                row(_c(_cap(month_name(y["due"]))), _day(y["due"], "", "mu"), _c(len(y["l"]), "", "mu"), _m(y["tot"], "r st"))
    else:
        infos = []
        for card in state["cards"]:
            opened = [y for y in invoices(state, card["id"]) if y["left"] > 0]
            infos.append({"k": card, "op": opened, "us": _sum(y["left"] for y in opened),
                          "late": _sum(y["left"] for y in opened if y["due"] < T), "nx": next((y for y in opened if y["due"] >= T), None)})
        used, late, limit = _sum(x["us"] for x in infos), _sum(x["late"] for x in infos), _sum(x["k"]["limit"] for x in infos)
        everyone = sorted(((y["due"], x["k"], y) for x in infos for y in x["op"]), key=lambda z: z[0])
        no_limit = sum(1 for x in infos if not x["k"]["limit"])
        free = lambda x: max(0, r2(x["k"]["limit"] - x["us"]))  # noqa: E731
        head("Cartões de crédito", "Limite, uso e faturas em aberto de todos os cartões.",
             ("Cartões", str(len(infos)), plural(sum(1 for x in infos if x["k"]["act"]), "ativo")), ("Situação", "Faturas em aberto"))
        doc["count"] = len(infos)
        kpi("Em faturas abertas", R(used), plural(len(everyone), "fatura"))
        kpi("Limite total", R(limit), f"{no_limit} sem limite informado" if no_limit else plural(len(infos), "cartão", "cartões"))
        kpi("Disponível", R(_sum(free(x) for x in infos if x["k"]["limit"])), "nos cartões com limite")
        kpi("Em atraso", R(late), "pague primeiro" if late else "nada em atraso", "err" if late else "ok")
        sec("01", "Cartões")
        if not infos:
            none("Nenhum cartão cadastrado.")
            return doc
        th("1fr 104px 104px 108px 150px", "Cartão", ("Limite",), ("Usado",), ("Disponível",), "Próxima fatura")
        for x in infos:
            k = x["k"]
            row(_c(k["name"] + ("" if k["act"] else " (inativo)"), ", ".join(v for v in (k["issuer"], k["brand"]) if v)),
                _m(k["limit"]) if k["limit"] else _c("Não informado", "", "r"),
                _m(x["us"], "r st", f"{round(x['us'] / k['limit'] * 100)}% do limite" if k["limit"] else ""),
                _m(free(x)) if k["limit"] else _c(),
                _c(R(x["nx"]["left"]), f"vence {D(x['nx']['due'])}") if x["nx"] else _c("Nada em aberto", "", "mu"))
        sec("02", "Faturas em aberto")
        if not everyone:
            none("Nenhuma fatura em aberto.")
        else:
            th("92px 1fr 180px 104px 110px", "Vencimento", "Cartão", "Conta que paga", "Situação", ("Falta pagar",))
            for due, k, y in everyone:
                row(_day(due, "", "rdx" if due < T else ""), _c(k["name"], plural(y["n_open"], "compra")), _c(account_name(state, k["acc"]), "", "mu"),
                    _c("Atrasada" if due < T else "Em aberto", "", "dt " + ("err" if due < T else "info")), _m(y["left"], "r st"))
            total("Total em aberto", used)
    if not doc["count"] and model not in {"paid", "acc", "car"}:
        del rows[1:]
        none("Nada para mostrar neste período.")
    return doc


# ---------------------------------------------------------------- PDF, planilha e prévia


def _weights(grid: str) -> list[float]:
    widths = [0.0 if g == "1fr" else float(g.removesuffix("px")) for g in grid.split()]
    rest = PAGE_PX - sum(widths)
    return [w or rest for w in widths]


def _split_tables(doc: dict[str, Any]) -> list[dict[str, Any]]:
    """Agrupa as linhas soltas em seções: título, cabeçalho, linhas."""
    tables: list[dict[str, Any]] = []
    for r in doc["rows"]:
        if r["k"] == "sec":
            tables.append({"n": r["cells"][0]["t"], "title": r["cells"][1]["t"], "head": None, "rows": []})
        elif r["k"] == "th":
            tables[-1]["head"] = r
        else:
            tables[-1]["rows"].append(r)
    return tables


def report_pdf(doc: dict[str, Any], *, issued_at: datetime, issued_by: str) -> bytes:
    W = PORTRAIT.content_width
    info = DocumentInfo(kind=doc["kind"], title=doc["title"], property_name=doc["farm"], issued_at=issued_at,
                        issued_by=issued_by, code=doc["code"], subtitle=doc["sub"])
    story: list[Any] = title_block(doc["eye"], doc["title"], doc["sub"])
    story += [meta_strip([Meta(m["l"], m["v"]) for m in doc["metas"]], W), Spacer(1, 18)]
    if doc["kpis"]:
        story += [KpiRow([Kpi(k["l"], k["v"].replace("R$ ", ""), k["h"], TONES.get(k["tone"]), "R$" if "R$" in k["v"] else "")
                          for k in doc["kpis"]], W), Spacer(1, 18)]
    if doc["notes"]:
        story += [callout("Em resumo", [(TONES[n["t"]], esc(n["x"])) for n in doc["notes"]], W), Spacer(1, 18)]
    if doc["bar"]:
        story += [keep(ChartTitle(doc["barT"]), _PartsBar(doc["bar"], W)), Spacer(1, 14)]
    for table in _split_tables(doc):
        story += section(table["title"], number=table["n"], min_space=120)
        head = table["head"]
        if not head:
            for r in table["rows"]:
                story += [cell(r["cells"][0]["t"], muted=True), Spacer(1, 16)]
            continue
        n = len(head["cells"])
        body: list[Any] = []
        for r in table["rows"]:
            if r["k"] == "gr":
                body.append(GroupRow(r["cells"][0]["t"], r["cells"][1]["t"]))
            elif r["k"] == "to":
                # o rótulo não cabe em coluna estreita de data: fica na de descrição
                at = 0 if head["g"].startswith("1fr") else 1
                line: list[Any] = [""] * n
                line[at], line[-1] = cell(r["cells"][0]["t"], strong=True), cell(r["cells"][1]["t"], strong=True, align="right")
                body.append(TotalRow(line))
            else:
                body.append([_pdf_cell(c) for c in r["cells"]])
        cols = [Col(c["t"], w, "right" if c["c"] == "r" else "left") for c, w in zip(head["cells"], _weights(head["g"]))]
        if cols[-1].align == "left" and any(r["k"] == "to" for r in table["rows"]):
            # total em tabela que termina em "Situação": o valor fica na coluna Valor
            at = max(i for i, c in enumerate(cols) if c.align == "right")
            for item in body:
                if isinstance(item, TotalRow):
                    item.cells[at], item.cells[-1] = item.cells[-1], "" if at != n - 1 else item.cells[-1]
        story += [data_table(cols, body, W), Spacer(1, 16)]
    while isinstance(story[-1], Spacer):  # um espaço no fim abriria uma página em branco
        story.pop()
    return build_pdf(info, story)


class _PartsBar(ProportionBar):
    """Barra dividida com legenda em colunas: categoria, valor e parte do total."""

    def __init__(self, parts: list[dict[str, Any]], width: float):
        super().__init__([(p["l"], p["w"], HexColor(p["k"])) for p in parts], width)
        self.parts, self.height = parts, 42

    def draw(self) -> None:
        c, f, total, x = self.canv, fonts(), sum(v for _, v, _ in self.segments) or 1, 0.0
        usable = self.width - 2 * (len(self.segments) - 1)
        for _, value, color in self.segments:
            w = max(1, usable * value / total)
            c.setFillColor(color)
            c.roundRect(x, self.height - 7, w, 7, min(2.5, w / 2), stroke=0, fill=1)
            x += w + 2
        col = self.width / len(self.parts)
        for i, part in enumerate(self.parts):
            left, text = i * col, part["l"]
            while len(text) > 3 and stringWidth(text, f.regular, 7.2) > col - 18:
                text = text[:-2].rstrip() + "…"
            c.setFillColor(HexColor(part["k"]))
            c.circle(left + 2.6, self.height - 18.4, 2.6, stroke=0, fill=1)
            c.setFont(f.regular, 7.2)
            c.setFillColor(PALETTE.ink_2)
            c.drawString(left + 9, self.height - 21, text)
            c.setFont(f.bold, 7.6)
            c.setFillColor(PALETTE.ink)
            c.drawString(left + 9, self.height - 32, f"{part['v']}, {part['p']}")


def _pdf_cell(c: dict[str, Any]) -> Any:
    css = c["c"].split()
    if "dt" in css:
        return StatusLabel(c["t"], TONES.get(css[-1], "muted"))
    if not c["t"]:
        return ""
    return cell(c["t"], align="right" if "r" in css else "left", strong="st" in css, muted="mu" in css, detail=c["s"],
                tone="danger" if "rdx" in css else None)


def report_xlsx(doc: dict[str, Any]) -> bytes:
    wb = Workbook()
    wb.remove(wb.active)
    head_fill, head_font = PatternFill("solid", fgColor="E6F4E2"), Font(bold=True, color="294127")
    for table in _split_tables(doc):
        base = re.sub(r"[\\/*?:\[\]]", " ", table["title"]).strip(" '")[:28] or "Planilha"
        name, n = base, 2
        while name.lower() in {s.title.lower() for s in wb.worksheets}:
            name, n = f"{base} {n}", n + 1
        ws = wb.create_sheet(name)
        if not table["head"]:
            for r in table["rows"]:
                ws.append([_safe(r["cells"][0]["t"])])
            continue
        heads = [c["t"] for c in table["head"]["cells"]]
        body = [r for r in table["rows"] if r["k"] == ""]
        extra = [i for i in range(len(heads)) if any(r["cells"][i]["s"] for r in body)]
        ws.append([x for i, h in enumerate(heads) for x in ((h, f"{h}, detalhe") if i in extra else (h,))])
        for r in body:
            line: list[Any] = []
            for i, c in enumerate(r["cells"]):
                line.append(c["v"] if "v" in c else date.fromisoformat(c["d"]) if c.get("d") else _safe(c["t"]))
                if i in extra:
                    line.append(_safe(c["s"]))
            ws.append(line)
        width = ws.max_column
        for r in table["rows"]:
            if r["k"] == "to":
                # total debaixo da coluna de valor, não da última
                at = next((i for i in range(width, 0, -1) if isinstance(ws.cell(2, i).value, float)), width)
                ws.append([r["cells"][0]["t"]] + [None] * (at - 2) + [r["cells"][1]["v"]])
                for c in ws[ws.max_row]:
                    c.font = Font(bold=True)
        for i in range(1, width + 1):
            longest = max(len(str(c.value or "")) for (c,) in ws.iter_rows(min_col=i, max_col=i))
            ws.column_dimensions[get_column_letter(i)].width = min(48, max(14, longest + 2))
            for (c,) in ws.iter_rows(min_row=2, min_col=i, max_col=i):
                if isinstance(c.value, float):
                    c.number_format = "#,##0.00"
                elif isinstance(c.value, date):
                    c.number_format, c.alignment = "dd/mm/yyyy", Alignment(horizontal="left")
        ws.freeze_panes = "A2"
        for c in ws[1]:
            c.fill, c.font = head_fill, head_font
    out = BytesIO()
    wb.save(out)
    return out.getvalue()


def report_preview(doc: dict[str, Any], pages: int) -> dict[str, Any]:
    """Primeira folha em miniatura, com o mesmo corte do papel."""
    left = 956 - 250 - (60 + len(doc["notes"]) * 20 if doc["notes"] else 0) - (94 if doc["bar"] else 0) + (0 if doc["kpis"] else 94)
    rows = []
    for r in doc["rows"]:
        if r["h"] + {"sec": 110, "th": 74, "gr": 37}.get(r["k"], 0) > left:
            break
        rows.append({"k": r["k"], "g": r["g"], "h": r["h"], "cells": [{"t": c["t"], "s": c["s"], "c": c["c"]} for c in r["cells"]]})
        left -= r["h"]
    keys = ("kind", "eye", "title", "sub", "metas", "kpis", "notes", "bar", "barT")
    return {
        "title": doc["title"], "count": doc["count"], "pages": pages,
        "thumb": {**{k: doc[k] for k in keys}, "first": True, "rows": rows, "mc": f"repeat({len(doc['metas'])},1fr)",
                  "hk": bool(doc["kpis"]), "hn": bool(doc["notes"]), "hb": bool(doc["bar"]), "cod": doc["code"],
                  "pn": f"Página 1 de {pages}"},
    }


__all__ = ["MODELS", "build_report", "count_pdf_pages", "report_pdf", "report_preview", "report_xlsx"]
