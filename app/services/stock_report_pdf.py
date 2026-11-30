"""Relatório de Estoque em PDF no padrão visual do pdf_kit.

Protótipo: `python -m app.services.stock_report_pdf saida.pdf` gera o relatório com
dados de exemplo. A ligação com a rota de exportação vem depois da aprovação do visual.
"""
from __future__ import annotations

import random
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from reportlab.platypus import Spacer

from app.services.pdf_kit import (
    PALETTE, PORTRAIT, ChartTitle, CheckBox, Col, ColumnChart, DocumentInfo, GroupRow, HBarChart, Kpi, KpiRow,
    Meta, MiniBar, ProportionBar, Series, StatusLabel, TotalRow, build_pdf, callout, cell, data_table, esc,
    fmt_compact_money, fmt_money, fmt_number, keep, meta_strip, note, section, side_by_side, styles,
    signature_lines, summary_lines, title_block, WriteIn,
)

STATUS = {
    "out": ("Zerado", "danger"),
    "low": ("Abaixo do mínimo", "warn"),
    "short": ("Acaba em breve", "warn"),
    "ok": ("Em dia", "ok"),
}
SHORT_DAYS = 10  # mesmo critério da aba Saldo (inputs_hub)
MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
          "outubro", "novembro", "dezembro"]


@dataclass
class StockItem:
    name: str
    category: str
    unit: str
    available: float
    minimum: float
    avg_cost: float
    days_left: int | None = None  # cobertura no ritmo de uso recente
    next_expiry: date | None = None
    status_override: str | None = None  # situação já calculada pelo sistema (aba Saldo)

    @property
    def value(self) -> float:
        return self.available * self.avg_cost

    @property
    def status(self) -> str:
        if self.status_override in STATUS:
            return self.status_override
        if self.available <= 0:
            return "out"
        if self.minimum and self.available < self.minimum:
            return "low"
        if self.days_left is not None and self.days_left <= SHORT_DAYS:
            return "short"
        return "ok"


@dataclass
class Movement:
    day: date
    kind: str  # "in" | "out"
    item: StockItem
    quantity: float
    place: str
    reference: str = ""
    amount: float | None = None  # valor registrado no lançamento (senão, custo médio)
    unit: str | None = None

    @property
    def value(self) -> float:
        return self.amount if self.amount is not None else self.quantity * self.item.avg_cost


@dataclass
class StockReportData:
    property_name: str
    property_detail: str
    responsible: str
    responsible_role: str
    issued_by: str
    issued_at: datetime
    start: date
    end: date
    code: str
    items: list[StockItem]
    movements: list[Movement]
    history: list[tuple[str, float, float]] = field(default_factory=list)  # (mês, entradas, saídas)


def _qty(value: float, unit: str) -> str:
    decimals = 0 if float(value).is_integer() else (1 if unit in {"t", "L", "kg"} else 2)
    return f"{fmt_number(value, decimals)} {unit}"


def _date(d: date | None) -> str:
    return d.strftime("%d/%m/%Y") if d else "—"


def build_stock_report_pdf(data: StockReportData) -> bytes:
    page = PORTRAIT
    W = page.content_width
    items = data.items
    total_value = sum(i.value for i in items)
    by_status: dict[str, list[StockItem]] = defaultdict(list)
    for i in items:
        by_status[i.status].append(i)
    attention = by_status["out"] + by_status["low"] + by_status["short"]
    ins = [m for m in data.movements if m.kind == "in"]
    outs = [m for m in data.movements if m.kind == "out"]
    in_total, out_total = sum(m.value for m in ins), sum(m.value for m in outs)
    days = (data.end - data.start).days + 1
    expiring = sorted((i for i in items if i.next_expiry and (i.next_expiry - data.end).days <= 60),
                      key=lambda i: i.next_expiry)
    categories: dict[str, list[StockItem]] = defaultdict(list)
    for i in items:
        categories[i.category].append(i)

    info = DocumentInfo(
        kind="Relatório de Estoque", title="Estoque de insumos", property_name=data.property_name,
        issued_at=data.issued_at, issued_by=data.issued_by, responsible=data.responsible,
        period_label=f"{_date(data.start)} a {_date(data.end)}", code=data.code, page=page,
        subtitle="Saldo, alertas e movimentações do período", keywords="SiSFarm, estoque, insumos",
    )

    story: list = []
    story += title_block(
        "Relatório · Insumos e combustíveis", "Estoque de insumos",
        f"Saldo na data de emissão, itens que pedem atenção e tudo o que entrou e saiu "
        f"entre {data.start.day} de {MONTHS[data.start.month - 1]} e {data.end.day} de "
        f"{MONTHS[data.end.month - 1]} de {data.end.year}.",
    )
    story.append(meta_strip([
        Meta("Propriedade", data.property_name, data.property_detail),
        Meta("Responsável", data.responsible, data.responsible_role),
        Meta("Período", info.period_label, f"{days} dias"),
        Meta("Emissão", data.issued_at.strftime("%d/%m/%Y, %H:%M"), f"Código {data.code}"),
    ], W))
    story.append(Spacer(1, 18))

    # ---------------------------------------------------------- indicadores
    n_att = len(attention)
    att_parts = []
    if by_status["out"]:
        att_parts.append(f"{len(by_status['out'])} zerados")
    if by_status["low"] or by_status["short"]:
        att_parts.append(f"{len(by_status['low']) + len(by_status['short'])} acabando")
    att_note = " · ".join(att_parts)
    story.append(KpiRow([
        Kpi("Valor em estoque", fmt_number(total_value, 2), f"{len(items)} itens em {len(categories)} grupos",
            prefix="R$"),
        Kpi("Pedem atenção", f"{n_att} itens", att_note, tone="danger" if by_status["out"] else "warn"),
        Kpi("Entradas no período", fmt_number(in_total, 2), f"{len(ins)} compras registradas", prefix="R$"),
        Kpi("Saídas no período", fmt_number(out_total, 2), f"{len(outs)} usos e abastecimentos", prefix="R$"),
    ], W))
    story.append(Spacer(1, 16))
    story.append(keep(
        ChartTitle(f"Situação dos {len(items)} itens"),
        ProportionBar([
            (STATUS["ok"][0], len(by_status["ok"]), PALETTE.brand),
            ("acabando ou abaixo do mínimo", len(by_status["low"]) + len(by_status["short"]), PALETTE.warn_dot),
            ("zerados", len(by_status["out"]), PALETTE.danger),
        ], W),
    ))
    story.append(Spacer(1, 18))

    # ---------------------------------------------------------- resumo em linguagem simples
    lines = []
    if by_status["out"]:
        names = " e ".join(i.name for i in by_status["out"][:2])
        lines.append(("danger", f"<b>{len(by_status['out'])} itens zerados:</b> {esc(names)}. "
                                f"Vale priorizar a compra antes das próximas aplicações."))
    low = by_status["low"] + by_status["short"]
    if low:
        reposicao = sum(_purchase_suggestion(i)[0] * i.avg_cost for i in attention if i.status != "short")
        lines.append(("warn", f"<b>{len(low)} itens abaixo do mínimo ou acabando.</b> Para voltar todos os "
                              f"itens de atenção ao estoque mínimo, a compra fica em torno de "
                              f"<b>{fmt_compact_money(reposicao)}</b>."))
    expired = [i for i in expiring if i.next_expiry < data.end]
    upcoming = [i for i in expiring if i.next_expiry >= data.end]
    if expired:
        names = ", ".join(f"{esc(i.name)} ({_date(i.next_expiry)})" for i in expired[:2])
        lines.append(("danger", f"<b>{len(expired)} {'lote vencido' if len(expired) == 1 else 'lotes vencidos'}"
                                f" ainda no estoque:</b> {names}. Não aplicar; separar para devolução ou descarte."))
    if upcoming:
        first = upcoming[0]
        lines.append(("info", f"<b>{len(upcoming)} {'lote vence' if len(upcoming) == 1 else 'lotes vencem'} "
                              f"em até 60 dias.</b> O primeiro é {esc(first.name)}, em {_date(first.next_expiry)}."))
    diff = in_total - out_total
    trend = "cresceu" if diff >= 0 else "diminuiu"
    lines.append(("ok", f"No período, o estoque <b>{trend} {fmt_compact_money(abs(diff))}</b>: entraram "
                        f"{fmt_compact_money(in_total)} e saíram {fmt_compact_money(out_total)}."))
    story.append(callout("Em resumo", lines, W))

    # ---------------------------------------------------------- 01 visão geral
    story += section("Visão geral", "Onde está o dinheiro parado e como o estoque se moveu nos últimos meses.",
                     number="01", min_space=230)
    cat_rows = sorted(((name, sum(i.value for i in lst)) for name, lst in categories.items()),
                      key=lambda r: r[1], reverse=True)
    half = (W - 26) / 2
    story.append(side_by_side([
        [ChartTitle("Valor em estoque por grupo", "Pelo custo médio de compra"), Spacer(1, 6),
         HBarChart([(n, v, fmt_money(v, 0)) for n, v in cat_rows], half)],
        [ChartTitle("Entradas e saídas por mês", "Últimos seis meses, em reais"), Spacer(1, 6),
         ColumnChart([h[0] for h in data.history],
                     [Series("Entradas", [h[1] for h in data.history], PALETTE.brand),
                      Series("Saídas", [h[2] for h in data.history], PALETTE.neutral_bar)],
                     half, height=118, axis_format=lambda v: f"{fmt_number(v / 1000, 0)} mil" if v else "0")],
    ], W, gap=26))

    # ---------------------------------------------------------- 02 atenção
    story += section("Precisa de atenção", "Itens zerados, abaixo do estoque mínimo ou que acabam em até 10 dias "
                     "no ritmo de uso atual.", number="02")
    rank = {"out": 0, "low": 1, "short": 2}
    rows = []
    for i in sorted(attention, key=lambda i: (rank[i.status], i.available / (i.minimum or 1))):
        label, tone = STATUS[i.status]
        ratio = i.available / i.minimum if i.minimum else (1.0 if i.available > 0 else 0.0)
        missing, _why = _purchase_suggestion(i)
        if i.status == "short":
            action, action_detail = "Programar compra", f"dura cerca de {i.days_left} dias"
        elif missing > 0:
            action, action_detail = f"Comprar {_qty(missing, i.unit)}", f"≈ {fmt_money(missing * i.avg_cost, 0)}"
        else:
            action, action_detail = "Repor o estoque", "sem mínimo cadastrado"
        rows.append([
            cell(i.name, detail=i.category),
            StatusLabel(label, tone),
            cell(_qty(i.available, i.unit), align="right"),
            cell(_qty(i.minimum, i.unit), align="right", muted=True),
            MiniBar(ratio, tone, caption=f"{min(ratio, 9.99) * 100:.0f}%"),
            cell(action, detail=action_detail),
        ])
    story.append(data_table([
        Col("Item", 27), Col("Situação", 17), Col("Saldo", 12, "right"), Col("Mínimo", 12, "right"),
        Col("Saldo / mínimo", 14), Col("O que fazer", 22),
    ], rows, W, keep_last=1))

    # ---------------------------------------------------------- 03 saldo por item
    story += section("Saldo por item", "Posição na data de emissão, agrupada por tipo de insumo. Valores pelo "
                     "custo médio de compra.", number="03")
    rows = []
    for name, value in cat_rows:
        lst = sorted(categories[name], key=lambda i: i.value, reverse=True)
        rows.append(GroupRow(name, fmt_money(value), f"{len(lst)} itens"))
        for i in lst:
            label, tone = STATUS[i.status]
            soon = i.next_expiry and (i.next_expiry - data.end).days <= 60
            rows.append([
                cell(i.name),
                cell(_qty(i.available, i.unit), align="right", strong=i.status == "out"),
                cell(_qty(i.minimum, i.unit) if i.minimum else "—", align="right", muted=True),
                cell(fmt_money(i.avg_cost), align="right", muted=True),
                cell(fmt_money(i.value), align="right"),
                cell(_date(i.next_expiry), align="right", muted=not soon, strong=bool(soon)),
                StatusLabel(label, tone),
            ])
    rows.append(TotalRow([
        cell("Total em estoque", strong=True), "", "", "", cell(fmt_money(total_value), align="right", strong=True),
        "", cell(f"{len(items)} itens", muted=True),
    ]))
    story.append(data_table([
        Col("Item", 27), Col("Saldo", 12, "right"), Col("Mínimo", 11, "right"), Col("Custo médio", 12, "right"),
        Col("Valor", 14, "right"), Col("Validade", 11, "right"), Col("Situação", 19),
    ], rows, W))

    # ---------------------------------------------------------- 04 movimentações
    story += section("Movimentações do período", "Compras que entraram no estoque e usos em talhões, máquinas "
                     "e abastecimentos, do mais recente para o mais antigo.", number="04")
    by_month: dict[tuple[int, int], list[Movement]] = defaultdict(list)
    for m in data.movements:
        by_month[(m.day.year, m.day.month)].append(m)
    rows = []
    for (year, month) in sorted(by_month, reverse=True):
        lst = sorted(by_month[(year, month)], key=lambda m: m.day, reverse=True)
        mi = sum(m.value for m in lst if m.kind == "in")
        mo = sum(m.value for m in lst if m.kind == "out")
        rows.append(GroupRow(f"{MONTHS[month - 1].capitalize()} de {year}", "",
                             f"{len(lst)} lançamentos  ·  entradas {fmt_money(mi)}  ·  saídas {fmt_money(mo)}"))
        for m in lst:
            entry = m.kind == "in"
            rows.append([
                cell(m.day.strftime("%d/%m"), muted=True),
                StatusLabel("Entrada" if entry else "Saída", "brand" if entry else "neutral"),
                cell(m.item.name),
                cell(m.place, muted=True, detail=m.reference),
                cell(("+ " if entry else "− ") + _qty(m.quantity, m.unit or m.item.unit), align="right"),
                cell(fmt_money(m.value), align="right"),
            ])
    story.append(data_table([
        Col("Data", 8), Col("Movimento", 12), Col("Item", 27), Col("Origem ou destino", 25),
        Col("Quantidade", 14, "right"), Col("Valor", 14, "right"),
    ], rows, W, keep_last=3))
    story.append(Spacer(1, 12))
    story.append(summary_lines([
        (f"Entradas ({len(ins)})", fmt_money(in_total)),
        (f"Saídas ({len(outs)})", fmt_money(out_total)),
        ("Variação do estoque", ("+ " if diff >= 0 else "− ") + fmt_money(abs(diff))),
    ], W))

    # ---------------------------------------------------------- como ler
    closing = section("Como ler este relatório")[1:]  # bloco inteiro junto, sem forçar página nova
    legend = [[StatusLabel(lbl, tone), Spacer(1, 2), note(txt)] for lbl, tone, txt in (
        ("Em dia", "ok", "Acima do mínimo e dura mais de 10 dias."),
        ("Acaba em breve", "warn", "Acima do mínimo, mas dura 10 dias ou menos no ritmo atual."),
        ("Abaixo do mínimo", "warn", "Saldo menor que o mínimo cadastrado."),
        ("Zerado", "danger", "Sem saldo disponível."),
    )]
    closing += [side_by_side(legend, W, gap=16), Spacer(1, 12), side_by_side([
        [note("<b>Valores</b> pelo custo médio das compras registradas. <b>Validade</b> é a do lote mais "
              "próximo de vencer, em destaque quando faltam até 60 dias.")],
        [note("Inclui os lançamentos feitos até a emissão. Ao falar deste relatório com a equipe ou "
              f"fornecedores, cite o código <b>{esc(data.code)}</b>.")],
    ], W, gap=30)]
    story.append(keep(*closing))
    return build_pdf(info, story)


# ------------------------------------------------------------------ modelos simples
#
# Relatórios curtos para quem só precisa de uma parte da informação. Valores em R$
# aparecem apenas quando `show_values=True` — quem chama decide pela permissão
# de acesso ao financeiro (page.finance).


def _intro(data: StockReportData, eyebrow: str, title: str, subtitle: str, *, period: bool = False) -> list:
    W = PORTRAIT.content_width
    when = (Meta("Período", f"{_date(data.start)} a {_date(data.end)}", f"{(data.end - data.start).days + 1} dias")
            if period else Meta("Posição em", _date(data.issued_at.date()), "saldo na hora da emissão"))
    return title_block(eyebrow, title, subtitle, compact=True) + [
        meta_strip([
            Meta("Propriedade", data.property_name, data.property_detail),
            when,
            Meta("Emissão", data.issued_at.strftime("%d/%m/%Y, %H:%M"), f"por {data.issued_by}"),
        ], W),
        Spacer(1, 16),
    ]


def _info(data: StockReportData, kind: str, title: str, code_suffix: str) -> DocumentInfo:
    return DocumentInfo(
        kind=kind, title=title, property_name=data.property_name, issued_at=data.issued_at,
        issued_by=data.issued_by, responsible=data.responsible, code=f"{data.code}-{code_suffix}",
        period_label=f"{_date(data.start)} a {_date(data.end)}", page=PORTRAIT, keywords="SiSFarm, estoque",
    )


def _by_category(items: list[StockItem]) -> list[tuple[str, list[StockItem]]]:
    groups: dict[str, list[StockItem]] = defaultdict(list)
    for i in items:
        groups[i.category].append(i)
    return [(name, sorted(lst, key=lambda i: i.name)) for name, lst in groups.items()]


def build_stock_list_pdf(data: StockReportData, *, show_values: bool = False) -> bytes:
    """O que tem no estoque: saldo de cada item, sem gráficos nem análises."""
    W = PORTRAIT.content_width
    items = data.items
    counts = defaultdict(int)
    for i in items:
        counts[i.status] += 1
    story = _intro(data, "Estoque · Lista", "O que tem no estoque",
                   "Saldo de cada item na data de emissão, separado por tipo.")
    story.append(keep(
        ChartTitle(f"{len(items)} itens cadastrados"),
        ProportionBar([("em dia", counts["ok"], PALETTE.brand),
                       ("acabando ou abaixo do mínimo", counts["low"] + counts["short"], PALETTE.warn_dot),
                       ("zerados", counts["out"], PALETTE.danger)], W),
    ))
    story.append(Spacer(1, 6))
    cols = [Col("Item", 36), Col("Saldo", 15, "right"), Col("Mínimo", 13, "right"), Col("Validade", 12, "right")]
    if show_values:
        cols.append(Col("Valor", 15, "right"))
    cols.append(Col("Situação", 19))
    rows: list = []
    for name, lst in _by_category(items):
        aside = fmt_money(sum(i.value for i in lst)) if show_values else ""
        rows.append(GroupRow(name, aside, f"{len(lst)} itens"))
        for i in lst:
            label, tone = STATUS[i.status]
            row = [cell(i.name), cell(_qty(i.available, i.unit), align="right", strong=True),
                   cell(_qty(i.minimum, i.unit) if i.minimum else "—", align="right", muted=True),
                   cell(_date(i.next_expiry), align="right", muted=True)]
            if show_values:
                row.append(cell(fmt_money(i.value), align="right"))
            row.append(StatusLabel(label, tone))
            rows.append(row)
    if show_values:
        rows.append(TotalRow([cell("Total em estoque", strong=True), "", "", "",
                              cell(fmt_money(sum(i.value for i in items)), align="right", strong=True), ""]))
    story += section("Saldo por item", min_space=120)
    story.append(data_table(cols, rows, W))
    return build_pdf(_info(data, "Lista do estoque", "O que tem no estoque", "LST"), story)


def _purchase_suggestion(i: StockItem) -> tuple[float, str]:
    if i.status == "short" and i.days_left:
        qty = round(i.available / i.days_left * 30)
        return qty, "30 dias de uso"
    missing = max(0.0, i.minimum - i.available)
    if missing <= 0 and i.minimum:  # saldo igual ao mínimo: repõe uma reserva mínima
        return i.minimum, "1 estoque mínimo"
    return missing, "até o mínimo" if missing else "sem mínimo cadastrado"


def build_purchase_list_pdf(data: StockReportData, *, show_values: bool = False) -> bytes:
    """Lista de compras: só o que precisa repor, com a quantidade sugerida e espaço para anotar."""
    W = PORTRAIT.content_width
    rank = {"out": 0, "low": 1, "short": 2}
    items = sorted((i for i in data.items if i.status in rank), key=lambda i: (rank[i.status], i.name))
    story = _intro(data, "Estoque · Compras", "Lista de compras",
                   "Itens zerados, abaixo do mínimo ou acabando, com a quantidade sugerida para comprar. "
                   "Marque o quadradinho quando o item for pedido.")
    cols = [Col("", 4), Col("Item", 30), Col("Situação", 18), Col("Tem hoje", 12, "right"),
            Col("Comprar", 15, "right")]
    if show_values:
        cols.append(Col("Estimativa", 13, "right"))
    cols.append(Col("Anotação", 20))
    rows: list = []
    total = 0.0
    for i in items:
        label, tone = STATUS[i.status]
        qty, why = _purchase_suggestion(i)
        row = [CheckBox(), cell(i.name, detail=i.category), StatusLabel(label, tone),
               cell(_qty(i.available, i.unit), align="right", muted=True),
               cell(_qty(qty, i.unit), align="right", strong=True, detail=why)]
        if show_values:
            total += qty * i.avg_cost
            row.append(cell(fmt_money(qty * i.avg_cost, 0), align="right"))
        row.append(WriteIn(18))
        rows.append(row)
    if not rows:
        story.append(callout("Nada para comprar agora", [("ok", "Todos os itens estão acima do mínimo e "
                                                                "duram mais de 10 dias.")], W))
    else:
        story.append(data_table(cols, rows, W, row_padding=7))
        if show_values:
            story += [Spacer(1, 12), summary_lines([("Itens", str(len(rows))),
                                                    ("Estimativa da compra", fmt_money(total))], W)]
            story.append(Spacer(1, 6))
            story.append(note("Estimativa pelo custo médio das últimas compras; o preço do fornecedor pode variar."))
    story.append(Spacer(1, 26))
    story.append(keep(signature_lines(["Pedido por", "Aprovado por", "Data"], W)))
    return build_pdf(_info(data, "Lista de compras", "Lista de compras", "CMP"), story)


def build_count_sheet_pdf(data: StockReportData, *, blind: bool = False) -> bytes:
    """Folha de contagem para conferir o depósito à mão. `blind` esconde o saldo do sistema."""
    W = PORTRAIT.content_width
    subtitle = ("Para conferir o estoque no depósito. Anote a quantidade encontrada de cada item; "
                "a diferença é lançada depois no SiSFarm.")
    if blind:
        subtitle += " O saldo do sistema não aparece, para a contagem não ser influenciada."
    story = _intro(data, "Estoque · Conferência", "Folha de contagem", subtitle)
    cols = [Col("Item", 36), Col("Unid.", 8, "center")]
    if not blind:
        cols.append(Col("No sistema", 14, "right"))
    cols += [Col("Contado", 16), Col("Observação", 26)]
    rows: list = []
    for name, lst in _by_category(data.items):
        rows.append(GroupRow(name, "", f"{len(lst)} itens"))
        for i in lst:
            row = [cell(i.name), cell(i.unit, align="center", muted=True)]
            if not blind:
                row.append(cell(fmt_number(i.available, 0 if float(i.available).is_integer() else 1),
                                align="right", muted=True))
            row += [WriteIn(16), WriteIn(16)]
            rows.append(row)
    story.append(data_table(cols, rows, W, row_padding=8, row_rules=False))
    story.append(Spacer(1, 26))
    story.append(keep(signature_lines(["Contado por", "Conferido por", "Data da contagem"], W)))
    return build_pdf(_info(data, "Folha de contagem", "Folha de contagem", "CNT"), story)


def build_movements_pdf(data: StockReportData, *, show_values: bool = False) -> bytes:
    """Entradas e saídas do período, em lista simples por mês."""
    W = PORTRAIT.content_width
    story = _intro(data, "Estoque · Movimentações", "Entradas e saídas",
                   "Tudo o que entrou e saiu do estoque no período, do mais recente para o mais antigo.", period=True)
    by_month: dict[tuple[int, int], list[Movement]] = defaultdict(list)
    for m in data.movements:
        by_month[(m.day.year, m.day.month)].append(m)
    cols = [Col("Data", 9), Col("Movimento", 13), Col("Item", 30), Col("Origem ou destino", 26),
            Col("Quantidade", 15, "right")]
    if show_values:
        cols.append(Col("Valor", 14, "right"))
    rows: list = []
    for (year, month) in sorted(by_month, reverse=True):
        lst = sorted(by_month[(year, month)], key=lambda m: m.day, reverse=True)
        n_in = sum(1 for m in lst if m.kind == "in")
        rows.append(GroupRow(f"{MONTHS[month - 1].capitalize()} de {year}", "",
                             f"{n_in} entradas · {len(lst) - n_in} saídas"))
        for m in lst:
            entry = m.kind == "in"
            row = [cell(m.day.strftime("%d/%m"), muted=True),
                   StatusLabel("Entrada" if entry else "Saída", "brand" if entry else "neutral"),
                   cell(m.item.name), cell(m.place, muted=True, detail=m.reference),
                   cell(("+ " if entry else "− ") + _qty(m.quantity, m.unit or m.item.unit), align="right")]
            if show_values:
                row.append(cell(fmt_money(m.value), align="right"))
            rows.append(row)
    story.append(data_table(cols, rows, W, keep_last=3))
    ins = [m for m in data.movements if m.kind == "in"]
    outs = [m for m in data.movements if m.kind == "out"]
    story.append(Spacer(1, 12))
    if show_values:
        story.append(summary_lines([(f"Entradas ({len(ins)})", fmt_money(sum(m.value for m in ins))),
                                    (f"Saídas ({len(outs)})", fmt_money(sum(m.value for m in outs))),
                                    ("Lançamentos", str(len(data.movements)))], W))
    else:
        story.append(summary_lines([("Entradas", str(len(ins))), ("Saídas", str(len(outs))),
                                    ("Lançamentos", str(len(data.movements)))], W, box_width=180))
    return build_pdf(_info(data, "Entradas e saídas", "Entradas e saídas", "MOV"), story)


def build_expiry_pdf(data: StockReportData, *, show_values: bool = False, horizon_days: int = 90,
                     include_expired: bool = True) -> bytes:
    """Validade dos produtos: lotes vencidos e que vencem em breve, do mais urgente para o menos."""
    W = PORTRAIT.content_width
    today = data.issued_at.date()
    lots = sorted((i for i in data.items if i.next_expiry and (i.next_expiry - today).days <= horizon_days
                   and (include_expired or i.next_expiry >= today)),
                  key=lambda i: i.next_expiry)
    story = _intro(data, "Estoque · Validades", "Validade dos produtos",
                   (f"Lotes vencidos e que vencem nos próximos {horizon_days} dias. " if include_expired else
                    f"Lotes que vencem nos próximos {horizon_days} dias (vencidos não incluídos). ")
                   + "Use primeiro o que vence antes.")
    groups = [
        ("Vencidos", "danger", lambda d: d < 0),
        ("Vencem em até 30 dias", "warn", lambda d: 0 <= d <= 30),
        (f"Vencem em 31 a {horizon_days} dias", "info", lambda d: d > 30),
    ]
    cols = [Col("Item", 38), Col("Saldo", 15, "right"), Col("Vence em", 14, "right"), Col("Prazo", 18)]
    if show_values:
        cols.append(Col("Valor", 15, "right"))
    rows: list = []
    for title, tone, rule in groups:
        lst = [i for i in lots if rule((i.next_expiry - today).days)]
        if not lst:
            continue
        aside = fmt_money(sum(i.value for i in lst)) if show_values else ""
        expired = tone == "danger"
        rows.append(GroupRow(title, aside, f"{len(lst)} {'lote' if len(lst) == 1 else 'lotes'}",
                             tone="danger" if expired else None))
        for i in lst:
            d = (i.next_expiry - today).days
            prazo = f"venceu há {-d} dias" if d < 0 else ("vence hoje" if d == 0 else f"faltam {d} dias")
            row = [cell(i.name, detail=i.category), cell(_qty(i.available, i.unit), align="right"),
                   cell(_date(i.next_expiry), align="right", strong=True, tone="danger" if expired else None),
                   StatusLabel(prazo, tone, emphasis=expired)]
            if show_values:
                row.append(cell(fmt_money(i.value), align="right"))
            rows.append(row)
    if rows:
        story.append(data_table(cols, rows, W))
        story.append(Spacer(1, 14))
        if include_expired:
            story.append(note("Produto vencido não deve ser aplicado. Separe o lote e confira com o agrônomo ou o "
                              "fornecedor a devolução ou o descarte correto da embalagem."))
    else:
        story.append(callout("Nenhum lote perto de vencer", [("ok", f"Nada vence nos próximos {horizon_days} dias.")], W))
    return build_pdf(_info(data, "Validade dos produtos", "Validade dos produtos", "VAL"), story)


@dataclass(frozen=True)
class ReportOption:
    key: str
    title: str
    description: str
    audience: str
    needs_values: bool = False  # só aparece para quem vê o financeiro
    values_optional: bool = False  # mostra "Incluir valores em R$" para quem vê o financeiro
    pages_hint: str = ""


REPORT_OPTIONS = (
    ReportOption("lista", "O que tem no estoque", "Saldo de cada item, separado por tipo, com a situação.",
                 "Toda a equipe", values_optional=True, pages_hint="1 a 2 páginas"),
    ReportOption("compras", "Lista de compras", "Só o que precisa repor, com a quantidade sugerida e espaço "
                 "para anotar.", "Quem faz as compras", values_optional=True, pages_hint="1 página"),
    ReportOption("contagem", "Folha de contagem", "Para imprimir e conferir o depósito à mão, com campos em "
                 "branco e assinaturas.", "Equipe do depósito", pages_hint="1 a 2 páginas"),
    ReportOption("validades", "Validade dos produtos", "Lotes vencidos e que vencem em breve, do mais urgente "
                 "para o menos.", "Depósito e aplicação", values_optional=True, pages_hint="1 página"),
    ReportOption("movimentacoes", "Entradas e saídas", "Lista simples de tudo o que entrou e saiu no período.",
                 "Conferência e gestão", values_optional=True, pages_hint="2 a 4 páginas"),
    ReportOption("completo", "Relatório completo", "Indicadores, gráficos, alertas, saldo e movimentações com "
                 "valores.", "Gestão e proprietário", needs_values=True, pages_hint="4 a 6 páginas"),
)


def report_options(can_view_values: bool) -> list[ReportOption]:
    return [o for o in REPORT_OPTIONS if can_view_values or not o.needs_values]


def build_stock_report(key: str, data: StockReportData, *, can_view_values: bool, include_values: bool = True,
                       blind: bool = False, horizon_days: int = 90, include_expired: bool = True) -> bytes:
    """Ponto único de geração. Valores em R$ só saem se o usuário pode vê-los E pediu."""
    show = can_view_values and include_values
    if key == "completo":
        if not can_view_values:
            raise PermissionError("Relatório completo exige acesso ao financeiro.")
        return build_stock_report_pdf(data)
    builders = {
        "lista": lambda: build_stock_list_pdf(data, show_values=show),
        "compras": lambda: build_purchase_list_pdf(data, show_values=show),
        "contagem": lambda: build_count_sheet_pdf(data, blind=blind),
        "validades": lambda: build_expiry_pdf(data, show_values=show, horizon_days=horizon_days,
                                              include_expired=include_expired),
        "movimentacoes": lambda: build_movements_pdf(data, show_values=show),
    }
    if key not in builders:
        raise ValueError(f"Relatório desconhecido: {key}")
    return builders[key]()


# ------------------------------------------------------------------ dados de exemplo


def demo_data() -> StockReportData:
    I = StockItem
    items = [
        I("Ureia 46% N", "Fertilizantes de solo", "kg", 0, 2000, 3.42, 0),
        I("Cloreto de potássio 60%", "Fertilizantes de solo", "kg", 3850, 2500, 3.95, 64),
        I("Formulado 20-05-20", "Fertilizantes de solo", "kg", 1200, 3000, 4.10, 9),
        I("MAP 11-52-00", "Fertilizantes de solo", "kg", 1650, 800, 5.20, 120),
        I("Sulfato de amônio", "Fertilizantes de solo", "kg", 2400, 1500, 2.35, 70),
        I("Nitrato de amônio", "Fertilizantes de solo", "kg", 900, 1000, 3.60, 18),
        I("Calcário dolomítico", "Fertilizantes de solo", "t", 38, 20, 165.00),
        I("Gesso agrícola", "Fertilizantes de solo", "t", 22, 10, 140.00),
        I("Fungicida azoxistrobina + ciproconazol", "Defensivos", "L", 48, 30, 168.00, 55, date(2027, 8, 15)),
        I("Fungicida tebuconazol", "Defensivos", "L", 18, 20, 74.50, 20, date(2027, 3, 30)),
        I("Inseticida tiametoxam", "Defensivos", "kg", 12.5, 8, 410.00, 80, date(2027, 1, 26)),
        I("Inseticida clorantraniliprole", "Defensivos", "L", 6, 4, 980.00, 90, date(2027, 9, 2)),
        I("Herbicida glifosato", "Defensivos", "L", 0, 60, 32.80, 0, date(2027, 5, 10)),
        I("Óleo mineral adjuvante", "Defensivos", "L", 95, 40, 18.90, 75, date(2026, 12, 18)),
        I("Acaricida abamectina", "Defensivos", "L", 14, 10, 96.00, 60, date(2026, 10, 30)),
        I("Ácido bórico", "Foliares e micronutrientes", "kg", 85, 50, 14.20, 90, date(2028, 2, 1)),
        I("Sulfato de zinco", "Foliares e micronutrientes", "kg", 140, 60, 9.80, 110, date(2026, 11, 20)),
        I("Sulfato de manganês", "Foliares e micronutrientes", "kg", 35, 40, 11.40, 25, date(2027, 11, 5)),
        I("Nitrato de cálcio", "Foliares e micronutrientes", "kg", 210, 100, 6.80, 65),
        I("Óleo diesel S10", "Combustíveis e lubrificantes", "L", 4200, 3000, 6.12, 12),
        I("Gasolina comum", "Combustíveis e lubrificantes", "L", 380, 200, 6.39, 40),
        I("Óleo hidráulico", "Combustíveis e lubrificantes", "L", 120, 60, 21.50, 95),
        I("Graxa de chassi", "Combustíveis e lubrificantes", "kg", 18, 10, 28.00, 120),
    ]
    by_name = {i.name: i for i in items}
    plots = ["Talhão 3 · Catuaí 144", "Talhão 7 · Mundo Novo", "Talhão 12 · Arara", "Talhão 5 · Catuaí 99",
             "Talhão 9 · Topázio"]
    machines = ["Trator 7225J", "Pulverizador Arbus 2000", "Colhedora K3", "Caminhonete S10"]
    suppliers = ["Agro Central Ltda.", "Casa do Adubo Patrocínio", "Posto Rodovia 365", "Cerrado Insumos"]
    rng = random.Random(2611)
    movements: list[Movement] = []
    start, end = date(2026, 9, 1), date(2026, 11, 29)
    buys = [("Ureia 46% N", 3000), ("Cloreto de potássio 60%", 4000), ("Formulado 20-05-20", 5000),
            ("Óleo diesel S10", 5000), ("Fungicida azoxistrobina + ciproconazol", 40), ("Sulfato de amônio", 3000),
            ("Óleo diesel S10", 4000), ("Herbicida glifosato", 100), ("Inseticida tiametoxam", 10),
            ("Gasolina comum", 400), ("Nitrato de cálcio", 200), ("Calcário dolomítico", 30)]
    for k, (name, qty) in enumerate(buys):
        day = start + timedelta(days=int(k * 88 / len(buys)) + rng.randint(0, 5))
        fuel = by_name[name].category.startswith("Combust")
        supplier = suppliers[2] if fuel else rng.choice([suppliers[0], suppliers[1], suppliers[3]])
        movements.append(Movement(min(day, end), "in", by_name[name], qty, supplier,
                                  f"NF-e {41820 + k * 37}"))
    uses = [("Ureia 46% N", 600, "p"), ("Formulado 20-05-20", 900, "p"), ("Cloreto de potássio 60%", 500, "p"),
            ("Óleo diesel S10", 380, "m"), ("Óleo diesel S10", 420, "m"), ("Herbicida glifosato", 24, "p"),
            ("Fungicida azoxistrobina + ciproconazol", 8, "p"), ("Sulfato de amônio", 450, "p"),
            ("Ácido bórico", 12, "p"), ("Sulfato de zinco", 18, "p"), ("Óleo mineral adjuvante", 15, "p"),
            ("Gasolina comum", 60, "m"), ("Fungicida tebuconazol", 6, "p"), ("Inseticida tiametoxam", 2.5, "p"),
            ("Óleo hidráulico", 20, "m"), ("Nitrato de amônio", 300, "p"), ("Sulfato de manganês", 10, "p"),
            ("Graxa de chassi", 3, "m"), ("Óleo diesel S10", 510, "m"), ("Herbicida glifosato", 36, "p"),
            ("Ureia 46% N", 800, "p"), ("Acaricida abamectina", 4, "p"), ("Formulado 20-05-20", 1100, "p"),
            ("Calcário dolomítico", 12, "p"), ("Óleo diesel S10", 460, "m"), ("Nitrato de cálcio", 40, "p"),
            ("Ureia 46% N", 1600, "p"), ("Gesso agrícola", 8, "p"), ("Óleo diesel S10", 390, "m"),
            ("Formulado 20-05-20", 1800, "p"), ("Herbicida glifosato", 40, "p")]
    for k, (name, qty, where) in enumerate(uses):
        day = start + timedelta(days=int(k * 88 / len(uses)) + rng.randint(0, 2))
        place = rng.choice(plots) if where == "p" else rng.choice(machines)
        ref = "Aplicação" if where == "p" else "Abastecimento"
        if name.startswith(("Ureia", "Formulado", "Cloreto", "Sulfato de amônio", "Nitrato de amônio", "Calc", "Gesso")):
            ref = "Adubação"
        movements.append(Movement(min(day, end), "out", by_name[name], qty, place, ref))
    def month_total(m, kind):
        return sum(x.value for x in movements if x.day.month == m and x.kind == kind)
    history = [("jun", 42800.0, 26100.0), ("jul", 35600.0, 30900.0), ("ago", 51200.0, 24400.0)]
    history += [(lbl, month_total(m, "in"), month_total(m, "out")) for lbl, m in (("set", 9), ("out", 10), ("nov", 11))]
    return StockReportData(
        property_name="Fazenda Bela Vista", property_detail="Patrocínio, MG · 182 ha de café",
        responsible="Mariana Souza", responsible_role="Gerente de produção", issued_by="Mariana Souza",
        issued_at=datetime(2026, 11, 29, 22, 14), start=start, end=end, code="EST-2611-0042",
        items=items, movements=movements, history=history,
    )


if __name__ == "__main__":
    from pathlib import Path

    out = Path(sys.argv[1] if len(sys.argv) > 1 else "relatorios-estoque")
    out.mkdir(parents=True, exist_ok=True)
    demo = demo_data()
    files = {
        "1-completo.pdf": build_stock_report("completo", demo, can_view_values=True),
        "2-o-que-tem-no-estoque.pdf": build_stock_report("lista", demo, can_view_values=False),
        "3-lista-de-compras.pdf": build_stock_report("compras", demo, can_view_values=True),
        "4-folha-de-contagem.pdf": build_stock_report("contagem", demo, can_view_values=False),
        "5-validade-dos-produtos.pdf": build_stock_report("validades", demo, can_view_values=False),
        "6-entradas-e-saidas.pdf": build_stock_report("movimentacoes", demo, can_view_values=False),
    }
    for name, pdf in files.items():
        (out / name).write_bytes(pdf)
        print(out / name, len(pdf))
