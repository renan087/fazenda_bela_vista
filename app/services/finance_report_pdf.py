"""Relatórios do Financeiro em PDF no padrão do pdf_kit.

Recebe dados já filtrados pelas rotas (mesmos filtros da tela) e só cuida da apresentação:
extrato financeiro, lançamentos, contas a pagar e contas a receber.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime

from reportlab.platypus import Spacer

from app.services.pdf_kit import (
    PALETTE, PORTRAIT, ChartTitle, Col, ColumnChart, DocumentInfo, GroupRow, HBarChart, Kpi, KpiRow, Meta,
    Series, StatusLabel, build_pdf, callout, cell, data_table, esc, fmt_compact_money, fmt_money, fmt_number,
    meta_strip, section, side_by_side, summary_lines, title_block,
)



def _n(count: int, word: str) -> str:
    """'1 lançamento', '3 lançamentos'."""
    return f"{count} {word}{'' if count == 1 else 's'}"


MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
          "outubro", "novembro", "dezembro"]


@dataclass
class FinanceHeader:
    property_name: str
    issued_by: str
    issued_at: datetime
    filters: str = ""  # resumo dos filtros aplicados na tela
    period_label: str = ""
    season_label: str = ""


def _date(d: date | None, fmt: str = "%d/%m/%Y") -> str:
    return d.strftime(fmt) if d else "—"


def _month_key(d: date | None) -> tuple[int, int]:
    return (d.year, d.month) if d else (0, 0)


def _month_label(key: tuple[int, int]) -> str:
    return f"{MONTHS[key[1] - 1].capitalize()} de {key[0]}" if key[0] else "Sem data"


def _info(h: FinanceHeader, kind: str, title: str, code: str) -> DocumentInfo:
    return DocumentInfo(kind=kind, title=title, property_name=h.property_name, issued_at=h.issued_at,
                        issued_by=h.issued_by, code=f"{code}-{h.issued_at:%y%m%d-%H%M}", page=PORTRAIT,
                        period_label=h.period_label, keywords="SiSFarm, financeiro")


def _intro(h: FinanceHeader, eyebrow: str, title: str, subtitle: str, second: Meta) -> list:
    W = PORTRAIT.content_width
    return title_block(eyebrow, title, subtitle, compact=True) + [
        meta_strip([
            Meta("Propriedade", h.property_name, h.season_label),
            second,
            Meta("Emissão", h.issued_at.strftime("%d/%m/%Y, %H:%M"), f"por {h.issued_by}"),
        ], W),
        Spacer(1, 16),
    ]


def _monthly_chart(points: list[tuple[date | None, float, float]], names: tuple[str, str], width: float):
    """Colunas por mês (até os 12 mais recentes); None quando há menos de 2 meses."""
    months: dict[tuple[int, int], list[float]] = defaultdict(lambda: [0.0, 0.0])
    for day, a, b in points:
        if day:
            months[_month_key(day)][0] += a
            months[_month_key(day)][1] += b
    keys = sorted(months)[-12:]
    if len(keys) < 2:
        return None
    labels = [f"{MONTHS[m - 1][:3]}/{str(y)[2:]}" if len(keys) > 6 else MONTHS[m - 1][:3] for y, m in keys]
    return ColumnChart(labels, [Series(names[0], [months[k][0] for k in keys], PALETTE.brand),
                                Series(names[1], [months[k][1] for k in keys], PALETTE.neutral_bar)],
                       width, height=120, axis_format=lambda v: fmt_compact_money(v).replace("R$ ", "") if v else "0")


# ---------------------------------------------------------------- extrato financeiro


@dataclass
class ExtractRow:
    day: date | None
    module: str
    description: str
    detail: str = ""
    debit: float = 0.0
    credit: float = 0.0
    balance: float = 0.0


def build_finance_extract_pdf(h: FinanceHeader, rows: list[ExtractRow]) -> bytes:
    """Extrato da Gestão financeira: créditos, débitos e saldo acumulado, na ordem dos lançamentos."""
    W = PORTRAIT.content_width
    credit = sum(r.credit for r in rows)
    debit = sum(r.debit for r in rows)
    final = rows[-1].balance if rows else 0.0
    story = _intro(h, "Financeiro · Extrato", "Extrato financeiro",
                   "Créditos, débitos e saldo acumulado de cada lançamento, na ordem em que aconteceram.",
                   Meta("Período", h.period_label or "Histórico completo", h.filters))
    story.append(KpiRow([
        Kpi("Créditos", fmt_number(credit, 2), f"{_n(sum(1 for r in rows if r.credit), 'lançamento')}", prefix="R$"),
        Kpi("Débitos", fmt_number(debit, 2), f"{_n(sum(1 for r in rows if r.debit), 'lançamento')}", prefix="R$"),
        Kpi("Saldo final", ("−" if final < 0 else "") + fmt_number(abs(final), 2),
            "negativo no fim do período" if final < 0 else "acumulado no fim do período",
            tone="danger" if final < 0 else None, prefix="R$"),
        Kpi("Lançamentos", str(len(rows)), h.season_label or "todas as safras"),
    ], W))
    chart = _monthly_chart([(r.day, r.credit, r.debit) for r in rows], ("Créditos", "Débitos"), W)
    if chart:
        story += section("Movimento por mês", number="01", min_space=200)
        story.append(chart)
    story += section("Lançamentos", "Saldo acumulado após cada lançamento.", number="02" if chart else "01")
    if not rows:
        story.append(callout("Nada para mostrar", [("info", "Nenhum lançamento encontrado para o período selecionado.")], W))
        return build_pdf(_info(h, "Extrato financeiro", "Extrato financeiro", "FIN"), story)
    by_month: dict[tuple[int, int], list[ExtractRow]] = defaultdict(list)
    for r in rows:
        by_month[_month_key(r.day)].append(r)
    table_rows: list = []
    for key in by_month:  # mantém a ordem original (cronológica) do extrato
        lst = by_month[key]
        table_rows.append(GroupRow(_month_label(key), fmt_money(lst[-1].balance),
                                   f"créditos {fmt_money(sum(r.credit for r in lst))} · débitos "
                                   f"{fmt_money(sum(r.debit for r in lst))}"))
        for r in lst:
            table_rows.append([
                cell(_date(r.day, "%d/%m"), muted=True),
                cell(r.description, detail=" · ".join(p for p in (r.module, r.detail) if p)),
                cell(fmt_money(r.debit) if r.debit else "—", align="right", muted=not r.debit),
                cell(fmt_money(r.credit) if r.credit else "—", align="right", muted=not r.credit),
                cell(fmt_money(r.balance), align="right", strong=True, tone="danger" if r.balance < 0 else None),
            ])
    story.append(data_table([Col("Data", 8), Col("Histórico", 44), Col("Débito", 15, "right"),
                             Col("Crédito", 15, "right"), Col("Saldo", 16, "right")], table_rows, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([("Créditos", fmt_money(credit)), ("Débitos", fmt_money(debit)),
                                            ("Saldo final", fmt_money(final))], W)]
    return build_pdf(_info(h, "Extrato financeiro", "Extrato financeiro", "FIN"), story)


# ---------------------------------------------------------------- lançamentos


@dataclass
class TransactionRow:
    day: date | None
    income: bool
    amount: float
    account: str = ""
    source: str = ""
    category: str = ""
    product: str = ""


def build_finance_transactions_pdf(h: FinanceHeader, rows: list[TransactionRow]) -> bytes:
    """Lançamentos das contas: receitas e despesas, com resultado e despesas por categoria."""
    W = PORTRAIT.content_width
    income = sum(r.amount for r in rows if r.income)
    expense = sum(r.amount for r in rows if not r.income)
    result = income - expense
    story = _intro(h, "Financeiro · Lançamentos", "Receitas e despesas",
                   "Lançamentos das contas da fazenda, com o resultado do período.",
                   Meta("Filtros", h.period_label or "Período: todos", h.filters))
    story.append(KpiRow([
        Kpi("Receitas", fmt_number(income, 2), f"{_n(sum(1 for r in rows if r.income), 'lançamento')}", prefix="R$"),
        Kpi("Despesas", fmt_number(expense, 2), f"{_n(sum(1 for r in rows if not r.income), 'lançamento')}", prefix="R$"),
        Kpi("Resultado", ("−" if result < 0 else "") + fmt_number(abs(result), 2),
            "despesas maiores que receitas" if result < 0 else "receitas menos despesas",
            tone="danger" if result < 0 else "ok", prefix="R$"),
        Kpi("Lançamentos", str(len(rows)), "no filtro aplicado"),
    ], W))
    by_cat: dict[str, float] = defaultdict(float)
    for r in rows:
        if not r.income:
            by_cat[r.category or "Sem categoria"] += r.amount
    top = sorted(by_cat.items(), key=lambda kv: kv[1], reverse=True)
    if len(top) > 6:
        top = top[:5] + [("Outras categorias", sum(v for _, v in top[5:]))]
    chart = _monthly_chart([(r.day, r.amount if r.income else 0.0, 0.0 if r.income else r.amount) for r in rows],
                           ("Receitas", "Despesas"), (W - 26) / 2)
    n = 1
    if top:
        story += section("Para onde foi o dinheiro", number=f"{n:02d}", min_space=210)
        n += 1
        bars = [ChartTitle("Despesas por categoria", "Maiores primeiro"), Spacer(1, 6),
                HBarChart([(name, v, fmt_money(v, 0)) for name, v in top], (W - 26) / 2 if chart else W)]
        if chart:
            story.append(side_by_side([bars, [ChartTitle("Receitas e despesas por mês", "Em reais"), Spacer(1, 6), chart]],
                                      W, gap=26))
        else:
            story += bars
    story += section("Lançamentos", "Do mais recente para o mais antigo.", number=f"{n:02d}")
    if not rows:
        story.append(callout("Nada para mostrar", [("info", "Nenhum lançamento encontrado com os filtros aplicados.")], W))
        return build_pdf(_info(h, "Receitas e despesas", "Receitas e despesas", "LAN"), story)
    by_month: dict[tuple[int, int], list[TransactionRow]] = defaultdict(list)
    for r in sorted(rows, key=lambda r: r.day or date.min, reverse=True):
        by_month[_month_key(r.day)].append(r)
    table_rows: list = []
    for key, lst in by_month.items():
        mi = sum(r.amount for r in lst if r.income)
        mo = sum(r.amount for r in lst if not r.income)
        table_rows.append(GroupRow(_month_label(key), ("+ " if mi >= mo else "− ") + fmt_money(abs(mi - mo)),
                                   f"receitas {fmt_money(mi)} · despesas {fmt_money(mo)}"))
        for r in lst:
            table_rows.append([
                cell(_date(r.day, "%d/%m"), muted=True),
                StatusLabel("Receita" if r.income else "Despesa", "brand" if r.income else "neutral"),
                cell(r.product or r.category or "—", detail=r.category if r.product else ""),
                cell(r.account or "—", muted=True, detail=r.source),
                cell(("+ " if r.income else "− ") + fmt_money(r.amount), align="right",
                     strong=r.income),
            ])
    story.append(data_table([Col("Data", 8), Col("Tipo", 13), Col("Descrição", 37), Col("Conta", 24),
                             Col("Valor", 18, "right")], table_rows, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([("Receitas", fmt_money(income)), ("Despesas", fmt_money(expense)),
                                            ("Resultado", ("− " if result < 0 else "+ ") + fmt_money(abs(result)))], W)]
    return build_pdf(_info(h, "Receitas e despesas", "Receitas e despesas", "LAN"), story)


# ---------------------------------------------------------------- contas a pagar / a receber


@dataclass
class InstallmentRow:
    due: date | None
    status: str  # paid | overdue | today | open
    amount: float
    description: str = ""
    category: str = ""
    account: str = ""
    source: str = ""
    installment: str = ""


INSTALLMENT_GROUPS = (
    ("overdue", "Atrasadas", "danger"),
    ("today", "Vencem hoje", "warn"),
    ("open", "Em aberto", "info"),
    ("paid", None, "ok"),
)


def build_finance_installments_pdf(h: FinanceHeader, rows: list[InstallmentRow], *, payable: bool,
                                   today: date) -> bytes:
    """Contas a pagar ou a receber: parcelas agrupadas pela situação, atrasadas primeiro."""
    W = PORTRAIT.content_width
    word = "pagar" if payable else "receber"
    done = "Pagas" if payable else "Recebidas"
    groups = {key: [r for r in rows if r.status == key] for key, *_ in INSTALLMENT_GROUPS}
    open_rows = groups["overdue"] + groups["today"] + groups["open"]
    soon = [r for r in groups["open"] if r.due and 0 < (r.due - today).days <= 7]
    total = sum(r.amount for r in rows)
    story = _intro(h, f"Financeiro · Contas a {word}", f"Contas a {word}",
                   f"Parcelas a {word} separadas pela situação, das atrasadas para as quitadas.",
                   Meta("Filtros", h.filters or "Em aberto", h.period_label))
    story.append(KpiRow([
        Kpi(f"A {word}", fmt_number(sum(r.amount for r in open_rows), 2), f"{_n(len(open_rows), 'parcela')} em aberto",
            prefix="R$"),
        Kpi("Atrasadas", fmt_number(sum(r.amount for r in groups["overdue"]), 2),
            f"{_n(len(groups['overdue']), 'parcela')}" if groups["overdue"] else "nenhuma atrasada",
            tone="danger" if groups["overdue"] else "ok", prefix="R$"),
        Kpi("Próximos 7 dias", fmt_number(sum(r.amount for r in soon + groups["today"]), 2),
            f"{_n(len(soon) + len(groups['today']), 'parcela')}", tone="warn" if soon or groups["today"] else None,
            prefix="R$"),
        Kpi(done, fmt_number(sum(r.amount for r in groups["paid"]), 2), f"{_n(len(groups['paid']), 'parcela')}",
            prefix="R$"),
    ], W))
    lines = []
    if groups["overdue"]:
        oldest = min(groups["overdue"], key=lambda r: r.due or date.max)
        days = (today - oldest.due).days if oldest.due else 0
        lines.append(("danger", f"<b>{len(groups['overdue'])} parcelas atrasadas</b> somam "
                                f"<b>{fmt_money(sum(r.amount for r in groups['overdue']))}</b>. A mais antiga venceu "
                                f"há {days} dias ({esc(oldest.description or oldest.category)})."))
    if soon or groups["today"]:
        lines.append(("warn", f"<b>{len(soon) + len(groups['today'])} parcelas vencem até "
                              f"{_date(date.fromordinal(today.toordinal() + 7))}</b>, somando "
                              f"{fmt_money(sum(r.amount for r in soon + groups['today']))}."))
    if lines:
        story += [Spacer(1, 14), callout("Em resumo", lines, W)]
    story += section("Parcelas", number="01")
    if not rows:
        story.append(callout("Nada para mostrar", [("info", "Nenhuma parcela encontrada com os filtros aplicados.")], W))
        return build_pdf(_info(h, f"Contas a {word}", f"Contas a {word}", "PAG" if payable else "REC"), story)
    table_rows: list = []
    labels = {"overdue": "Atrasada", "today": "Vence hoje", "open": "Em aberto", "paid": "Paga" if payable else "Recebida"}
    for key, title, tone in INSTALLMENT_GROUPS:
        lst = sorted(groups[key], key=lambda r: r.due or date.max, reverse=key == "paid")
        if not lst:
            continue
        table_rows.append(GroupRow(title or done, fmt_money(sum(r.amount for r in lst)),
                                   f"{len(lst)} {'parcela' if len(lst) == 1 else 'parcelas'}",
                                   tone="danger" if key == "overdue" else None))
        for r in lst:
            late = key == "overdue"
            prazo = ""
            if r.due and key != "paid":
                d = (r.due - today).days
                prazo = f"há {-d} dias" if d < 0 else ("hoje" if d == 0 else f"em {d} dias")
            table_rows.append([
                cell(_date(r.due), strong=late, tone="danger" if late else None, detail=prazo),
                cell(r.description or r.category or "—", detail=r.category if r.description else ""),
                cell(r.account or "—", muted=True, detail=r.source),
                cell(r.installment, align="center", muted=True),
                cell(fmt_money(r.amount), align="right", strong=True),
                StatusLabel(labels.get(key, ""), tone, emphasis=late),
            ])
    story.append(data_table([Col("Vencimento", 13), Col("Descrição", 31), Col("Conta", 19), Col("Parc.", 7, "center"),
                             Col("Valor", 14, "right"), Col("Situação", 16)], table_rows, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([(f"Em aberto ({len(open_rows)})", fmt_money(sum(r.amount for r in open_rows))),
                                            (f"{done} ({len(groups['paid'])})", fmt_money(sum(r.amount for r in groups['paid']))),
                                            ("Soma das parcelas", fmt_money(total))], W)]
    return build_pdf(_info(h, f"Contas a {word}", f"Contas a {word}", "PAG" if payable else "REC"), story)


# ---------------------------------------------------------------- dados de exemplo (prévia)


def demo() -> dict[str, bytes]:
    import random

    rng = random.Random(7)
    now = datetime(2026, 11, 29, 22, 14)
    today = now.date()
    h = FinanceHeader("Fazenda Bela Vista", "Mariana Souza", now, filters="Todas as contas",
                      period_label="01/06/2026 a 29/11/2026", season_label="Safra 2026/27")
    cats = ["Adubos e corretivos", "Defensivos", "Mão de obra", "Combustível", "Manutenção de máquinas",
            "Energia elétrica", "Arrendamento", "Frete"]
    accounts = ["Sicoob · Conta fazenda", "Banco do Brasil · Custeio", "Caixa da fazenda"]
    tx = []
    for k in range(64):
        day = date(2026, 6, 1).fromordinal(date(2026, 6, 1).toordinal() + rng.randint(0, 181))
        if rng.random() < 0.18:
            tx.append(TransactionRow(day, True, round(rng.uniform(18000, 96000), 2), rng.choice(accounts), "Vendas",
                                     "Venda de café", f"Café arábica · {rng.randint(40, 220)} sacas"))
        else:
            cat = rng.choice(cats)
            tx.append(TransactionRow(day, False, round(rng.uniform(380, 21000), 2), rng.choice(accounts),
                                     rng.choice(["Contas", "Estoque", "Manutenções"]), cat, f"{cat} · NF {rng.randint(1200, 9800)}"))
    balance = 0.0
    extract = []
    for r in sorted(tx, key=lambda r: r.day):
        balance += r.amount if r.income else -r.amount
        extract.append(ExtractRow(r.day, r.source, r.product, r.account, 0.0 if r.income else r.amount,
                                  r.amount if r.income else 0.0, round(balance, 2)))
    inst = []
    for k in range(26):
        due = today.fromordinal(today.toordinal() + rng.randint(-40, 75))
        status = "paid" if due < today and rng.random() < 0.6 else ("overdue" if due < today else ("today" if due == today else "open"))
        cat = rng.choice(cats)
        inst.append(InstallmentRow(due, status, round(rng.uniform(900, 18500), 2), f"{cat} · NF {rng.randint(1200, 9800)}",
                                   cat, rng.choice(accounts), "Contas", f"{rng.randint(1, 3)}/3"))
    return {
        "financeiro-extrato.pdf": build_finance_extract_pdf(h, extract),
        "financeiro-lancamentos.pdf": build_finance_transactions_pdf(h, tx),
        "financeiro-contas-a-pagar.pdf": build_finance_installments_pdf(
            FinanceHeader("Fazenda Bela Vista", "Mariana Souza", now, filters="Todos os status"), inst, payable=True, today=today),
        "financeiro-contas-a-receber.pdf": build_finance_installments_pdf(
            FinanceHeader("Fazenda Bela Vista", "Mariana Souza", now, filters="Todos os status"), inst[:9], payable=False, today=today),
    }


if __name__ == "__main__":
    import sys
    from pathlib import Path

    out = Path(sys.argv[1] if len(sys.argv) > 1 else ".")
    out.mkdir(parents=True, exist_ok=True)
    for name, pdf in demo().items():
        (out / name).write_bytes(pdf)
        print(out / name, len(pdf))
