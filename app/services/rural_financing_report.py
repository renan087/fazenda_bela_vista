"""Relatórios de Financiamentos rurais: os mesmos dados viram PDF, planilha e prévia na tela."""

from __future__ import annotations

import re
from datetime import date, datetime
from io import BytesIO
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from reportlab.platypus import Spacer

from app.services.pdf_kit import (
    PALETTE, PORTRAIT, ChartTitle, Col, ColumnChart, DocumentInfo, GroupRow, Kpi, KpiRow, Meta, Series,
    StatusLabel, TotalRow, build_pdf, cell, data_table, fmt_compact_money, keep, meta_strip, section,
    signature_lines, title_block,
)
from app.services.rural_financing_calc import add_months, round2
from app.services.rural_financing_state import (
    br_date, br_money, br_number, contract_facts, contract_status, is_released, open_rows, owed, paid_total, row_name,
)

MODELS = {
    "div": ("Quanto devo", "Cada contrato com o valor pago e o que falta.", "quanto-devo"),
    "par": ("Parcelas a vencer", "O que vence no período, ano por ano.", "parcelas-a-vencer"),
    "pag": ("Pagamentos feitos", "Tudo o que já foi pago ao banco, com a data e a conta.", "pagamentos-feitos"),
    "con": ("Ficha de um contrato", "Dados da cédula e todas as parcelas.", "ficha-do-contrato"),
    "all": ("Relatório completo", "Indicadores, gráfico, contratos, parcelas e pagamentos.", "financiamentos"),
}
SCOPES = {"ab": "Contratos em aberto", "qui": "Contratos quitados", "tudo": "Todos os contratos"}
TONES = {"ok": "ok", "done": "ok", "err": "danger", "am": "warn", "info": "info"}


def _sum(items: Any) -> float:
    return round2(sum(items))


def _iso(raw: str | None) -> str:
    try:
        return date.fromisoformat((raw or "").strip()).isoformat()
    except ValueError:
        return ""


def resolve_options(raw: dict[str, str], state: dict[str, Any], today: date) -> dict[str, Any]:
    """Confere as escolhas do modal. Com `contrato_unico` só valem a ficha, as parcelas e os pagamentos dele."""
    contracts = state["cs"]
    chosen = next((c for c in contracts if str(c["id"]) == (raw.get("contrato") or "")), None)
    only = raw.get("unico") == "1" and chosen is not None
    if raw.get("unico") == "1" and chosen is None:
        raise ValueError("Contrato não encontrado nesta fazenda.")
    model = raw.get("modelo") if raw.get("modelo") in MODELS else ("con" if only else "div")
    if only and model not in {"con", "par", "pag"}:
        model = "con"
    period, start, end = raw.get("periodo") or "tudo", "", ""
    if model in {"par", "pag"} and period != "tudo":
        if period == "datas":
            start, end = _iso(raw.get("de")), _iso(raw.get("ate"))
            if not start or not end:
                raise ValueError("Escolha as duas datas.")
            if end < start:
                raise ValueError("A data final vem antes da inicial.")
        elif period == "12":
            end = add_months(today, 12).isoformat()
        elif period == "ano2":
            end = date(today.year + 1, 12, 31).isoformat()
        elif period == "ano":
            start, end = date(today.year, 1, 1).isoformat(), today.isoformat()
        elif period == "12m":
            start, end = add_months(today, -12).isoformat(), today.isoformat()
    return {
        "model": model,
        "scope": raw.get("contratos") if raw.get("contratos") in SCOPES else "ab",
        "contract": chosen or (contracts[0] if contracts else None),
        "only": only,
        "start": start,
        "end": end,
        "split": raw.get("separar") != "0",
        "sign": raw.get("assinatura") == "1",
    }


def _t(text: Any, *, strong: bool = False, muted: bool = False, dot: str = "", detail: str = "") -> dict[str, Any]:
    return {"t": text, "strong": strong, "muted": muted, "dot": dot, "detail": detail}


def _n(value: float, *, strong: bool = False) -> dict[str, Any]:
    return {"n": round2(value), "strong": strong}


def _d(iso: str, *, dot: str = "") -> dict[str, Any]:
    return {"d": iso, "dot": dot}


def _split(on: bool, *cells: Any) -> list[Any]:
    return list(cells) if on else []


def _contracts_table(contracts: list[dict[str, Any]], today: date) -> dict[str, Any]:
    rows = []
    for c in contracts:
        tone, label = contract_status(c, today)
        nxt, live = next(iter(open_rows(c)), None), is_released(c)
        rows.append([
            _t(c["title"], strong=True, detail=f"{c['bankName']} · {c['line']}"),
            _n(c["principal"]), _n(paid_total(c)),
            _n(owed(c), strong=True) if live else _t("–"),
            _d(nxt["due"]) if nxt and live else _t("–"),
            _t(label, dot=tone),
        ])
    return {
        "title": "Contratos",
        "empty": "Nenhum contrato nesta escolha.",
        "cols": [("Contrato", 32, ""), ("Contratado", 14, "r"), ("Já pago", 13, "r"), ("Falta pagar", 14, "r"),
                 ("Próxima", 12, "r"), ("Situação", 18, "")],
        "rows": rows,
        "total": [_t("Total"), _n(_sum(c["principal"] for c in contracts)), _n(_sum(paid_total(c) for c in contracts)),
                  _n(_sum(owed(c) for c in contracts if is_released(c))), _t(""), _t("")],
    }


def _due_table(items: list[tuple[dict, dict]], split: bool, today: date) -> dict[str, Any]:
    rows: list[Any] = []
    year = ""
    for c, r in items:
        if r["due"][:4] != year:
            year = r["due"][:4]
            rows.append({"group": year, "aside": _sum(x["total"] for _, x in items if x["due"][:4] == year)})
        rows.append([_d(r["due"], dot="err" if r["due"] < today.isoformat() else ""), _t(c["title"]),
                     _t(row_name(r), muted=True), *_split(split, _n(r["prin"]), _n(r["int"])), _n(r["total"], strong=True)])
    return {
        "title": "Parcelas",
        "empty": "Nenhuma parcela neste período.",
        "cols": [("Vencimento", 14, ""), ("Contrato", 32, ""), ("Parcela", 14, ""),
                 *_split(split, ("Capital", 15, "r"), ("Juros", 14, "r")), ("Total", 16, "r")],
        "rows": rows,
        "total": [_t("Total"), _t(""), _t(""), *_split(split, _n(_sum(r["prin"] for _, r in items)),
                  _n(_sum(r["int"] for _, r in items))), _n(_sum(r["total"] for _, r in items))],
    }


def _paid_table(items: list[dict[str, Any]], split: bool) -> dict[str, Any]:
    return {
        "title": "Pagamentos",
        "empty": "Nenhum pagamento neste período.",
        "cols": [("Pago em", 13, ""), ("Contrato", 27, ""), ("Parcela", 14, ""), ("Conta", 22, ""),
                 *_split(split, ("Capital", 13, "r"), ("Juros", 12, "r")), ("Total", 14, "r")],
        "rows": [[_d(p["date"]), _t(p["title"]), _t(p["name"], muted=True), _t(p["account"], muted=True),
                  *_split(split, _n(p["prin"]), _n(p["int"])), _n(p["total"], strong=True)] for p in items],
        "total": [_t("Total"), _t(""), _t(""), _t(""), *_split(split, _n(_sum(p["prin"] for p in items)),
                  _n(_sum(p["int"] for p in items))), _n(_sum(p["total"] for p in items))],
    }


def _contract_rows_table(c: dict[str, Any], split: bool, today: date) -> dict[str, Any]:
    live, rows = is_released(c), []
    for i, r in enumerate(c["rows"]):
        left = _sum(x["prin"] for x in c["rows"][i + 1:]) + (c["extra"] if r["paid"] else 0)
        late = live and r["total"] > 0 and r["due"] < today.isoformat()
        if r["paid"]:
            status = _t(f"Paga em {br_date(r['paidAt'])}", dot="ok")
        else:
            label = "Prevista" if not live else "Sem cobrança" if r["total"] <= 0 else "Atrasada" if late else "A vencer"
            status = _t(label, dot="err" if late else "mute")
        rows.append([_t(row_name(r), strong=True), _d(r["due"]), *_split(split, _n(r["prin"]), _n(r["int"])),
                     _n(r["total"], strong=True), _n(left), status])
    return {
        "title": "Parcelas",
        "empty": "Nenhuma parcela neste contrato.",
        "cols": [("Parcela", 14, ""), ("Vencimento", 14, ""), *_split(split, ("Capital", 14, "r"), ("Juros", 13, "r")),
                 ("Total", 14, "r"), ("Saldo restante", 16, "r"), ("Situação", 21, "")],
        "rows": rows,
        "total": None,
    }


def build_report(state: dict[str, Any], options: dict[str, Any], *, farm_name: str, today: date) -> dict[str, Any]:
    """Conteúdo do relatório, sem formato."""
    contracts, model, split = state["cs"], options["model"], options["split"]
    accounts = {a["id"]: a["name"] for a in state["accs"]}
    chosen = options["contract"]
    scoped = [c for c in contracts if not options["only"] or c is chosen]
    live = [c for c in scoped if is_released(c)]
    due = sorted(((c, r) for c in live for r in open_rows(c)), key=lambda x: (x[1]["due"], x[0]["id"]))
    by_id = {c["id"]: c for c in scoped}
    paid = []
    for e in state["ext"]:
        if e["kind"] != "pay" or e["cid"] not in by_id:
            continue
        c, total = by_id[e["cid"]], -e["amt"]
        row = next((r for r in c["rows"] if e["key"] == f"p{r['id']}"), None)
        paid.append({"title": c["title"], "date": e["date"], "name": row_name(row) if row else "Adiantamento",
                     "account": accounts.get(e["acc"], "Não informada"), "total": total,
                     "prin": row["prin"] if row else total, "int": round2(total - row["prin"]) if row else 0.0})
    paid.sort(key=lambda p: p["date"], reverse=True)
    inside = lambda iso: (not options["start"] or iso >= options["start"]) and (not options["end"] or iso <= options["end"])  # noqa: E731

    title, subtitle, _ = MODELS[model]
    start, end = options["start"], options["end"]
    period = "Tudo" if not start and not end else f"Até {br_date(end)}" if not start else f"{br_date(start)} a {br_date(end)}"
    who = chosen["title"] if options["only"] and chosen else "Todos os contratos"
    tables: list[dict[str, Any]] = []
    facts: list[tuple[str, str]] = []
    years: list[tuple[int, float, float]] = []
    count = 0

    if model == "div":
        cs = [c for c in contracts if options["scope"] == "tudo"
              or (contract_status(c, today)[0] == "done") == (options["scope"] == "qui")]
        count, period, who = len(cs), "Posição de hoje", SCOPES[options["scope"]]
        tables = [_contracts_table(cs, today)]
        kpis = [("Falta pagar", br_money(_sum(owed(c) for c in cs if is_released(c)))),
                ("Já pago", br_money(_sum(paid_total(c) for c in cs))),
                ("Contratado", br_money(_sum(c["principal"] for c in cs))), ("Contratos", str(count))]
    elif model == "par":
        items = [x for x in due if inside(x[1]["due"])]
        count, tables = len(items), [_due_table(items, split, today)]
        kpis = [("Total a vencer", br_money(_sum(r["total"] for _, r in items))),
                ("Capital", br_money(_sum(r["prin"] for _, r in items))),
                ("Juros", br_money(_sum(r["int"] for _, r in items))), ("Parcelas", str(count))]
    elif model == "pag":
        done = [p for p in paid if inside(p["date"])]
        count, tables = len(done), [_paid_table(done, split)]
        kpis = [("Total pago", br_money(_sum(p["total"] for p in done))),
                ("Capital", br_money(_sum(p["prin"] for p in done))),
                ("Juros", br_money(_sum(p["int"] for p in done))), ("Pagamentos", str(count))]
    elif model == "con":
        period, kpis = "Posição de hoje", []
        if chosen:
            count, who, title = 1, chosen["bankName"], chosen["title"]
            subtitle = ", ".join(t for t in (chosen["bankName"], chosen["line"], chosen["number"]) if t)
            facts = contract_facts(chosen, accounts.get(chosen["acc"], ""))
            tables = [_contract_rows_table(chosen, split, today)]
            kpis = [("Contratado", br_money(chosen["principal"])), ("Já pago", br_money(paid_total(chosen))),
                    ("Falta pagar" if is_released(chosen) else "Previsão a pagar", br_money(owed(chosen))),
                    ("Situação", contract_status(chosen, today)[1])]
    else:
        count, period = len(contracts), "Posição de hoje"
        if due:
            first, last = int(due[0][1]["due"][:4]), int(due[-1][1]["due"][:4])
            years = [(y, _sum(r["prin"] for _, r in due if r["due"][:4] == str(y)),
                      _sum(r["int"] for _, r in due if r["due"][:4] == str(y))) for y in range(first, last + 1)]
        pending = _sum(d["amt"] for c in contracts for d in c["disb"] if not d["done"])
        kpis = [("Falta pagar", br_money(_sum(owed(c) for c in live))),
                ("Já pago", br_money(_sum(paid_total(c) for c in live))),
                ("Próxima parcela", br_money(due[0][1]["total"]) if due else "Nenhuma"),
                ("O banco vai liberar", br_money(pending))]
        tables = [_contracts_table(contracts, today), {**_due_table(due, split, today), "title": "Parcelas a vencer"},
                  {**_paid_table(paid, split), "title": "Pagamentos feitos"}]

    return {
        "model": model,
        "count": count,
        "title": title,
        "subtitle": subtitle,
        "eyebrow": "Financiamentos rurais · " + ("Ficha do contrato" if model == "con" else MODELS[model][0]),
        "farm": farm_name,
        "metas": [("Propriedade", farm_name),
                  ("Banco" if model == "con" else "Contrato" if options["only"] else "Contratos", who),
                  ("Período", period), ("Emissão", f"{today:%d/%m/%Y}")],
        "kpis": kpis,
        "facts": facts,
        "years": years,
        "tables": tables,
        "sign": options["sign"],
        "code": f"FIN-{model.upper()}-{today:%Y%m%d}",
    }


def _text(c: dict[str, Any]) -> str:
    if "n" in c:
        return br_number(c["n"])
    return br_date(c["d"]) if "d" in c else str(c["t"])


def report_pdf(report: dict[str, Any], *, issued_at: datetime, issued_by: str) -> bytes:
    W = PORTRAIT.content_width
    info = DocumentInfo(kind="Financiamentos rurais", title=report["title"], property_name=report["farm"],
                        issued_at=issued_at, issued_by=issued_by, code=report["code"], subtitle=report["subtitle"])
    story: list[Any] = title_block(report["eyebrow"], report["title"], report["subtitle"])
    story += [meta_strip([Meta(label, value) for label, value in report["metas"]], W), Spacer(1, 18)]
    if report["kpis"]:
        kpis = [Kpi(label, value.removeprefix("R$ "), prefix="R$" if value.startswith("R$ ") else "")
                for label, value in report["kpis"]]
        story += [KpiRow(kpis, W, height=58), Spacer(1, 18)]
    if report["years"]:
        names = [f"’{y % 100:02d}" if len(report["years"]) > 12 else str(y) for y, _, _ in report["years"]]
        story += [keep(
            ChartTitle("Quanto vence em cada ano"),
            ColumnChart(names, [Series("Valor emprestado", [a for _, a, _ in report["years"]], PALETTE.brand),
                                Series("Juros", [b for _, _, b in report["years"]], PALETTE.accent)],
                        W, 150, axis_format=fmt_compact_money),
        ), Spacer(1, 12)]
    if report["facts"]:
        story += section("Dados do contrato")
        # dados curtos em duas colunas; textos longos ocupam a linha toda
        short = [f for f in report["facts"] if len(f[1]) <= 34]
        wide = [f for f in report["facts"] if len(f[1]) > 34]
        pairs = [short[i:i + 2] for i in range(0, len(short), 2)]
        rows2 = [[c for label, value in pair for c in (cell(label, muted=True), cell(value, strong=True))] for pair in pairs]
        rows2 = [r + [""] * (4 - len(r)) for r in rows2]
        story.append(data_table([Col("", 20), Col("", 30), Col("", 20), Col("", 30)], rows2, W, row_padding=3.6))
        if wide:
            story.append(data_table([Col("", 20), Col("", 80)],
                                    [[cell(label, muted=True), cell(value, strong=True)] for label, value in wide], W,
                                    row_padding=3.6))
        story.append(Spacer(1, 16))
    for table in report["tables"]:
        story += section(table["title"], min_space=120)
        if not table["rows"]:
            story += [cell(table["empty"], muted=True), Spacer(1, 16)]
            continue

        def render(c: dict[str, Any], align: str, total: bool = False) -> Any:
            if c.get("dot") and "t" in c:
                return StatusLabel(_text(c), TONES.get(c["dot"], "muted"))
            return cell(_text(c), align="right" if align == "r" else "left", strong=total or c.get("strong", False),
                        muted=c.get("muted", False), detail=c.get("detail", ""), tone="danger" if c.get("dot") else None)

        aligns = [a for _, _, a in table["cols"]]
        rows: list[Any] = [
            GroupRow(r["group"], br_money(r["aside"])) if isinstance(r, dict)
            else [render(c, a) for c, a in zip(r, aligns)]
            for r in table["rows"]
        ]
        if table["total"]:
            rows.append(TotalRow([render(c, a, True) if _text(c) else "" for c, a in zip(table["total"], aligns)]))
        story += [data_table([Col(h, w, "right" if a == "r" else "left") for h, w, a in table["cols"]], rows, W),
                  Spacer(1, 16)]
    if report["sign"]:
        story.append(keep(signature_lines(["Responsável pela fazenda", "Conferido por"], W)))
    return build_pdf(info, story)


def _safe(value: Any) -> Any:
    """Texto digitado pelo usuário nunca vira fórmula na planilha."""
    return "'" + value if isinstance(value, str) and value[:1] in "=+-@" else value


def report_xlsx(report: dict[str, Any]) -> bytes:
    wb = Workbook()
    wb.remove(wb.active)
    head_fill, head_font = PatternFill("solid", fgColor="E6F4E2"), Font(bold=True, color="294127")
    if report["facts"]:
        ws = wb.create_sheet("Contrato")
        ws.append(["Campo", "Informação"])
        for label, value in [("Nome", report["title"]), *report["facts"]]:
            ws.append([label, _safe(value)])
        ws.column_dimensions["A"].width, ws.column_dimensions["B"].width = 28, 60
    for table in report["tables"]:
        ws = wb.create_sheet(table["title"][:31])
        ws.append([h for h, _, _ in table["cols"]])
        for row in table["rows"]:
            if not isinstance(row, dict):
                ws.append([c["n"] if "n" in c else date.fromisoformat(c["d"]) if c.get("d") else _safe(_text(c)) for c in row])
        last = ws.max_row
        if table["total"] and last > 1:
            ws.append(["Total"] + [c.get("n") for c in table["total"][1:]])
            for c in ws[ws.max_row]:
                c.font = Font(bold=True)
        for i, (_, weight, _) in enumerate(table["cols"], start=1):
            ws.column_dimensions[get_column_letter(i)].width = max(14, weight)
            for (c,) in ws.iter_rows(min_row=2, min_col=i, max_col=i):
                if isinstance(c.value, (float, int)):
                    c.number_format = "#,##0.00"
                elif isinstance(c.value, date):
                    c.number_format, c.alignment = "dd/mm/yyyy", Alignment(horizontal="left")
    for ws in wb.worksheets:
        ws.freeze_panes = "A2"
        for c in ws[1]:
            c.fill, c.font = head_fill, head_font
    out = BytesIO()
    wb.save(out)
    return out.getvalue()


def count_pdf_pages(pdf: bytes) -> int:
    return max(1, len(re.findall(rb"/Type\s*/Page(?![a-zA-Z])", pdf)))


def report_preview(report: dict[str, Any], pages: int, *, limit: int = 30) -> dict[str, Any]:
    """Primeira folha em miniatura e as primeiras linhas da planilha."""
    rows: list[dict[str, Any]] = []
    grid: list[dict[str, Any]] = []

    def put(cls: str, cols: str, height: int, cells: list[dict[str, str]]) -> dict[str, Any]:
        row = {"cls": cls, "cols": cols, "h": height, "cells": cells}
        rows.append(row)
        return row

    def view(c: dict[str, Any], align: str) -> dict[str, str]:
        css = " ".join(t for t in ("r" if align == "r" else "", "st" if c.get("strong") else "",
                                   "mu" if c.get("muted") else "", "dt " + {"done": "ok"}.get(c["dot"], c["dot"]) if c.get("dot") else "") if t)
        return {"t": _text(c), "c": css, "s": c.get("detail", "")}

    if report["facts"]:
        put("sec", "1fr", 54, [{"t": "Dados do contrato", "c": "", "s": ""}])
        for label, value in report["facts"]:
            put("kv2", "200px minmax(0,1fr)", 27, [{"t": label, "c": "", "s": ""}, {"t": value, "c": "st", "s": ""}])
    for index, table in enumerate(report["tables"]):
        if len(rows) > limit:
            break
        cols = " ".join(f"minmax(0,{w}fr)" for _, w, _ in table["cols"])
        aligns = [a for _, _, a in table["cols"]]
        put("sec", "1fr", 54, [{"t": table["title"], "c": "", "s": ""}])
        head = put("th", cols, 26, [{"t": h, "c": a, "s": ""} for h, _, a in table["cols"]])
        if index == 0:
            grid.append(head)
        for r in table["rows"][:limit]:
            if isinstance(r, dict):
                put("gr", "1fr auto", 34, [{"t": r["group"], "c": "", "s": ""}, {"t": br_money(r["aside"]), "c": "", "s": ""}])
                continue
            row = put("", cols, 40 if r[0].get("detail") else 27, [view(c, a) for c, a in zip(r, aligns)])
            if index == 0 and len(grid) < 6:
                grid.append(row)
    top = max((a + b for _, a, b in report["years"]), default=0) or 1
    lines = sum(1 for t in report["tables"] for r in t["rows"] if not isinstance(r, dict))
    return {
        "count": report["count"],
        "pages": pages,
        "lines": lines,
        "grid": grid,
        "thumb": {
            "kind": "Financiamentos rurais", "eye": report["eyebrow"], "title": report["title"], "sub": report["subtitle"],
            "metas": [{"l": a, "v": b} for a, b in report["metas"]], "kpis": [{"l": a, "v": b} for a, b in report["kpis"]],
            "chart": bool(report["years"]), "code": report["code"], "day": report["metas"][3][1], "of": pages,
            "bars": [{"y": y, "a": a / top * 96, "b": b / top * 96} for y, a, b in report["years"]],
            "rows": rows,
        },
    }
