"""Exportação de Equipe e diárias (Excel e PDF) por período.

Valores em R$ só saem com a permissão de ver valores (o encarregado recebe só dias e quantidades);
CPF, telefone e Pix só com a permissão de dados pessoais.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from io import BytesIO

from sqlalchemy.orm import Session

from app.models import Farm, Plot
from app.models.team import LaborAdvance, LaborEntry, LaborSettlement, TeamWorker
from app.services.team.access import TeamAccess, require
from app.services.team import entries as entries_mod

KIND_LABEL = {"fixo": "Fixo", "diarista": "Diarista", "producao": "Por produção", "empreiteiro": "Empreiteiro"}
MAX_DAYS = 400
UNIT = {"combinado": "combinado", "diaria": "dia", "meia": "dia", "fixo": "dia", "hora": "h", "empreita": "empreita"}


def _brl(value) -> str:
    n = round(float(value or 0), 2)
    s = f"{abs(n):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return ("-" if n < 0 else "") + "R$ " + s


def _qty(value) -> str:
    return f"{float(value or 0):g}".replace(".", ",")


def collect(db: Session, access: TeamAccess, farm: Farm, start: date, end: date) -> dict:
    require(access, "view")
    if end < start:
        raise ValueError("A data final precisa ser depois da inicial.")
    if (end - start).days > MAX_DAYS:
        raise ValueError("Escolha um período de até 13 meses.")
    org = farm.organization_id
    plot_names = {p.id: p.name for p in db.query(Plot).filter(Plot.farm_id == farm.id)}
    rows = (
        db.query(LaborEntry)
        .filter(LaborEntry.farm_id == farm.id, LaborEntry.status != "cancelado", LaborEntry.kind != "ajuste_fixo",
                LaborEntry.work_date >= start, LaborEntry.work_date <= end)
        .order_by(LaborEntry.work_date, LaborEntry.id)
        .all()
    )
    entries, by_person, by_plot = [], {}, defaultdict(float)
    for e in rows:
        name = e.worker.display_name if e.worker else ""
        plots = [plot_names.get(a.plot_id, "Geral da fazenda") for a in e.allocations] or ["Geral da fazenda"]
        service = entries_mod.entry_title(e)
        entries.append({"date": e.work_date, "name": name, "service": service, "quantity": float(e.quantity),
                        "unit": e.unit_label or UNIT.get(e.kind, ""),
                        "plots": ", ".join(plots), "amount": float(e.amount)})
        p = by_person.setdefault(e.worker_id, {"name": name, "days": set(), "amount": 0.0})
        p["days"].add(e.work_date)
        p["amount"] += float(e.amount)
        for a in e.allocations:
            by_plot[plot_names.get(a.plot_id, "Geral da fazenda")] += float(a.amount)
    people = sorted(({"name": v["name"], "days": len(v["days"]), "amount": v["amount"]} for v in by_person.values()), key=lambda r: r["name"])
    data = {"farm": farm.name, "start": start, "end": end, "values": access.values, "entries": entries, "people": people,
            "plots": sorted(by_plot.items(), key=lambda kv: -kv[1]) if access.values else []}
    workers = db.query(TeamWorker).filter(TeamWorker.organization_id == org).order_by(TeamWorker.name).all()
    data["workers"] = [{
        "name": w.name, "nickname": w.nickname or "", "kind": KIND_LABEL.get(w.kind, w.kind), "role": w.role_title or "",
        "crew": w.crew.name if w.crew else "", "active": "Sim" if w.is_active else "Não",
        "salary": float(w.monthly_salary) if access.values and w.monthly_salary is not None else None,
        "cpf": w.cpf if access.personal else None, "phone": w.phone if access.personal else None,
        "pix": w.pix_key if access.personal else None,
    } for w in workers]
    if access.values:
        advs = (db.query(LaborAdvance).filter(LaborAdvance.farm_id == farm.id, LaborAdvance.status != "cancelado",
                                              LaborAdvance.advance_date >= start, LaborAdvance.advance_date <= end)
                .order_by(LaborAdvance.advance_date, LaborAdvance.id).all())
        names = {w.id: w.display_name for w in workers}
        data["advances"] = [{"date": a.advance_date, "name": names.get(a.worker_id, ""), "amount": float(a.amount),
                             "method": a.method, "over": "Sim" if a.over_balance else "Não"} for a in advs]
        sets = (db.query(LaborSettlement).filter(LaborSettlement.farm_id == farm.id, LaborSettlement.status == "confirmado",
                                                 LaborSettlement.period_end >= start, LaborSettlement.period_start <= end)
                .order_by(LaborSettlement.period_end, LaborSettlement.id).all())
        data["settlements"] = [{"period": f"{s.period_start:%d/%m/%Y} a {s.period_end:%d/%m/%Y}", "name": names.get(i.worker_id, ""),
                                "days": float(i.days), "worked": float(i.worked_amount), "adjust": float(i.fixed_adjustment),
                                "advances": float(i.advances_deducted), "net": float(i.net_amount)}
                               for s in sets for i in s.items]
    return data


def build_xlsx(data: dict) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill

    wb = Workbook()
    head_font, head_fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="446A36")
    money, day_fmt = '"R$" #,##0.00', "DD/MM/YYYY"

    def sheet(ws, title, headers, rows, money_cols=(), date_cols=()):
        ws.title = title
        ws.append(headers)
        for c in ws[1]:
            c.font, c.fill, c.alignment = head_font, head_fill, Alignment(vertical="center")
        for r in rows:
            ws.append(r)
        for idx in money_cols:
            for (cell,) in ws.iter_rows(min_row=2, min_col=idx, max_col=idx):
                cell.number_format = money
        for idx in date_cols:
            for (cell,) in ws.iter_rows(min_row=2, min_col=idx, max_col=idx):
                cell.number_format = day_fmt
        for i, h in enumerate(headers, start=1):
            width = max([len(str(h))] + [len(str(ws.cell(row=r, column=i).value or "")) for r in range(2, min(ws.max_row, 300) + 1)])
            ws.column_dimensions[ws.cell(row=1, column=i).column_letter].width = min(max(width + 2, 10), 48)
        ws.freeze_panes = "A2"

    v = data["values"]
    h = ["Data", "Pessoa", "Serviço", "Quantidade", "Medida", "Setores"] + (["Valor"] if v else [])
    sheet(wb.active, "Dias de trabalho", h,
          [[e["date"], e["name"], e["service"], e["quantity"], e["unit"], e["plots"]] + ([e["amount"]] if v else []) for e in data["entries"]],
          money_cols=(7,) if v else (), date_cols=(1,))
    h = ["Pessoa", "Dias trabalhados"] + (["Valor trabalhado"] if v else [])
    sheet(wb.create_sheet(), "Resumo por pessoa", h,
          [[p["name"], p["days"]] + ([p["amount"]] if v else []) for p in data["people"]], money_cols=(3,) if v else ())
    personal = any(w["cpf"] is not None for w in data["workers"])
    h = ["Nome", "Apelido", "Tipo", "Função", "Equipe", "Ativo"] + (["Salário"] if v else []) + (["CPF", "Telefone", "Pix"] if personal else [])
    sheet(wb.create_sheet(), "Pessoas", h,
          [[w["name"], w["nickname"], w["kind"], w["role"], w["crew"], w["active"]] + ([w["salary"]] if v else [])
           + ([w["cpf"] or "", w["phone"] or "", w["pix"] or ""] if personal else []) for w in data["workers"]],
          money_cols=(7,) if v else ())
    if v:
        sheet(wb.create_sheet(), "Custo por setor", ["Setor", "Mão de obra"], [list(kv) for kv in data["plots"]], money_cols=(2,))
        sheet(wb.create_sheet(), "Vales", ["Data", "Pessoa", "Valor", "Forma", "Acima do saldo"],
              [[a["date"], a["name"], a["amount"], a["method"], a["over"]] for a in data["advances"]], money_cols=(3,), date_cols=(1,))
        sheet(wb.create_sheet(), "Acertos", ["Período", "Pessoa", "Dias", "Trabalhado", "Ajuste do salário", "Vales descontados", "Valor pago"],
              [[s["period"], s["name"], s["days"], s["worked"], s["adjust"], s["advances"], s["net"]] for s in data["settlements"]],
              money_cols=(4, 5, 6, 7))
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def build_pdf(data: dict) -> bytes:
    from reportlab.lib.colors import HexColor
    from reportlab.lib.pagesizes import A4
    from reportlab.pdfgen import canvas

    buf = BytesIO()
    c = canvas.Canvas(buf, pagesize=A4)
    w, h = A4
    ink, sub, line, brand = HexColor("#16201A"), HexColor("#5B6660"), HexColor("#E3E8E2"), HexColor("#446A36")
    v = data["values"]
    state = {"y": h - 56, "page": 1}

    def footer():
        c.setFont("Helvetica", 8)
        c.setFillColor(sub)
        c.drawString(40, 28, f"{data['farm']} · Equipe e diárias · {data['start']:%d/%m/%Y} a {data['end']:%d/%m/%Y}")
        c.drawRightString(w - 40, 28, f"Página {state['page']}")

    def need(space):
        if state["y"] - space < 48:
            footer()
            c.showPage()
            state["page"] += 1
            state["y"] = h - 56

    def title(text):
        need(48)
        state["y"] -= 10
        c.setFillColor(ink)
        c.setFont("Helvetica-Bold", 12)
        c.drawString(40, state["y"], text)
        state["y"] -= 18

    def table(cols, rows, empty="Nada no período."):
        """cols: lista de (rótulo, x, alinhamento 'l'|'r')."""
        def head():
            c.setFont("Helvetica-Bold", 8.5)
            c.setFillColor(sub)
            for label, x, al in cols:
                (c.drawRightString if al == "r" else c.drawString)(x, state["y"], label)
            state["y"] -= 6
            c.setStrokeColor(line)
            c.line(40, state["y"], w - 40, state["y"])
            state["y"] -= 12
        head()
        if not rows:
            c.setFont("Helvetica", 9)
            c.setFillColor(sub)
            c.drawString(40, state["y"], empty)
            state["y"] -= 16
            return
        for r in rows:
            if state["y"] < 64:
                need(9999)
                head()
            c.setFont("Helvetica", 9)
            c.setFillColor(ink)
            for (label, x, al), val in zip(cols, r):
                text = str(val)
                if al != "r" and len(text) > 46:
                    text = text[:45] + "…"
                (c.drawRightString if al == "r" else c.drawString)(x, state["y"], text)
            state["y"] -= 14

    c.setFillColor(brand)
    c.rect(0, h - 8, w, 8, stroke=0, fill=1)
    c.setFillColor(ink)
    c.setFont("Helvetica-Bold", 18)
    c.drawString(40, state["y"], "Equipe e diárias")
    c.setFont("Helvetica", 10)
    c.setFillColor(sub)
    c.drawString(40, state["y"] - 16, f"{data['farm']} · {data['start']:%d/%m/%Y} a {data['end']:%d/%m/%Y}")
    state["y"] -= 44
    total_days = sum(p["days"] for p in data["people"])
    c.setFillColor(ink)
    c.setFont("Helvetica", 10)
    resumo = f"{len(data['people'])} pessoas · {total_days} dias registrados"
    if v:
        resumo += f" · {_brl(sum(p['amount'] for p in data['people']))} de mão de obra"
    c.drawString(40, state["y"], resumo)
    state["y"] -= 14

    title("Resumo por pessoa")
    cols = [("Pessoa", 40, "l"), ("Dias", 380 if v else w - 40, "r")] + ([("Valor trabalhado", w - 40, "r")] if v else [])
    table(cols, [[p["name"], p["days"]] + ([_brl(p["amount"])] if v else []) for p in data["people"]])
    if v:
        title("Custo por setor")
        table([("Setor", 40, "l"), ("Mão de obra", w - 40, "r")], [[k, _brl(val)] for k, val in data["plots"]])
    title("Dias de trabalho")
    cols = [("Data", 40, "l"), ("Pessoa", 100, "l"), ("Serviço", 240, "l"), ("Qtd.", 380, "r"), ("Setores", 392, "l")]
    if v:
        cols.append(("Valor", w - 40, "r"))
    table(cols, [[f"{e['date']:%d/%m/%Y}", e["name"][:24], e["service"][:24], f"{_qty(e['quantity'])} {e['unit']}".strip(),
                  e["plots"][:22 if v else 34]] + ([_brl(e["amount"])] if v else []) for e in data["entries"]])
    if v:
        title("Vales")
        table([("Data", 40, "l"), ("Pessoa", 110, "l"), ("Forma", 330, "l"), ("Valor", w - 40, "r")],
              [[f"{a['date']:%d/%m/%Y}", a["name"], a["method"], _brl(a["amount"])] for a in data["advances"]])
        title("Acertos")
        table([("Período", 40, "l"), ("Pessoa", 180, "l"), ("Trabalhado", 400, "r"), ("Vales", 470, "r"), ("Pago", w - 40, "r")],
              [[s["period"], s["name"][:26], _brl(s["worked"] + s["adjust"]), _brl(s["advances"]), _brl(s["net"])] for s in data["settlements"]])
    footer()
    c.showPage()
    c.save()
    return buf.getvalue()
