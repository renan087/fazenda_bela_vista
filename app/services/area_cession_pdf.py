"""PDF do contrato de cessão do imóvel (comodato, arrendamento ou parceria), A4 em pé, no desenho aprovado no canvas.

Primeiro as partes, o imóvel e a relação entre elas em quadros; depois as cláusulas, as assinaturas de todos os cedentes,
de quem recebe e de duas testemunhas. Cada folha leva o cabeçalho da empresa, o número da folha e o espaço das rubricas.
"""

from __future__ import annotations

import io
from datetime import date
from typing import Any

from reportlab.lib.utils import simpleSplit
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfgen import canvas as pdfcanvas

from app.services.area_report import PAGE_H, PAGE_W, K, _Page, _register_fonts

INK, SUB, LINE, BOX, DARK = "#16201A", "#5B6660", "#E3E8E2", "#DCE3DA", "#294127"
EB = "#66716A"
LEFT, RIGHT, TOP = 40.0, 754.0, 38.0
WIDTH = RIGHT - LEFT
FOOT_Y = 1078.0  # linha do rodapé
BOTTOM = FOOT_Y - 14
MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"]
ORDINAL = ["primeira", "segunda", "terceira", "quarta", "quinta", "sexta", "sétima", "oitava", "nona", "décima"]
PARAGRAPH = ["primeiro", "segundo", "terceiro", "quarto", "quinto", "sexto", "sétimo", "oitavo"]


def _w(text: str, size: float, weight: int) -> float:
    return pdfmetrics.stringWidth(text, f"Inter-{weight}", size)


def _lines(text: str, size: float, weight: int, width: float) -> list[str]:
    return simpleSplit(text or "-", f"Inter-{weight}", size, width) or ["-"]


def long_date(d: date | None) -> str:
    return f"{d.day:02d} de {MONTHS[d.month - 1]} de {d.year}" if d else "____ de ______________ de ______"


def place_label(location: str) -> str:
    """'Carinhanha, BA' vira 'Carinhanha (BA)'."""
    from app.services.ibge_municipalities import parse_location_uf_city

    uf, city = parse_location_uf_city(location)
    return f"{city} ({uf})" if city and uf else (city or str(location or "").strip())


def ha_label(value: float | None) -> str:
    if not value:
        return "-"
    return f"{value:,.4f}".replace(",", "X").replace(".", ",").replace("X", ".") + " hectares"


def _join(items: list[str]) -> str:
    items = [x for x in items if x]
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " e " + items[-1] if items else ""


class _Doc:
    def __init__(self, total: int, footer: str, rubrics: int, head: dict) -> None:
        self.total, self.footer, self.rubrics, self.head = total, footer, rubrics, head
        self.buffer = io.BytesIO()
        self.c = pdfcanvas.Canvas(self.buffer, pagesize=(PAGE_W * K, PAGE_H * K))
        self.c.setTitle(footer.split(" · ")[0])
        self.p = _Page(self.c)
        self.page = 1
        self._top()

    def _top(self) -> None:
        from PIL import Image

        y = TOP
        logo = self.head.get("logo")
        drawn = False
        if logo:
            try:
                img = Image.open(io.BytesIO(logo)).convert("RGBA")
                scale = min(150 / img.width, 44 / img.height)
                w, h = img.width * scale, img.height * scale
                self.p.png(img, LEFT, y + (44 - h) / 2, w, h)
                drawn = True
            except Exception:  # logotipo ilegível: sai o nome da empresa
                drawn = False
        if not drawn and self.head.get("name"):
            self.p.text(LEFT, y + 28, self.head["name"], 15, 700, DARK)
        lines = [x for x in (self.head.get("name", "") if drawn else "", " · ".join(x for x in (self.head.get("document", ""), self.head.get("city", "")) if x)) if x]
        for i, line in enumerate(lines):
            self.p.text(RIGHT, y + 18 + i * 14.5, line, 10.5, 400, SUB, align="right")
        self.y = y + 44 + 14

    def foot(self) -> None:
        self.p.line(LEFT, FOOT_Y, RIGHT, FOOT_Y, LINE)
        self.p.text(LEFT, FOOT_Y + 16, self.footer, 10, 400, SUB)
        self.p.text(LEFT, FOOT_Y + 30, f"Página {self.page} de {self.total}", 10, 400, SUB)
        x = RIGHT
        for _ in range(self.rubrics):
            self.p.line(x - 44, FOOT_Y + 30, x, FOOT_Y + 30, "#9AA59E")
            x -= 52
        self.p.text(x - 4, FOOT_Y + 30, "Rubricas", 10, 400, SUB, align="right")

    def need(self, height: float) -> None:
        if self.y + height > BOTTOM:
            self.foot()
            self.c.showPage()
            self.page += 1
            self._top()

    def finish(self) -> bytes:
        self.foot()
        self.c.save()
        return self.buffer.getvalue()

    # ---------------------------------------------------------------- peças

    def title(self, text: str) -> None:
        self.p.text(LEFT, self.y + 24, text, 26, 800, INK, spacing=-0.5)
        self.y += 34
        self.p.rect(LEFT, self.y, WIDTH, 2, INK)
        self.y += 16

    def heading(self, n: int, text: str) -> None:
        self.p.rect(LEFT, self.y, 20, 20, DARK, radius=6)
        self.p.text(LEFT + 10, self.y + 14, str(n), 11, 700, "#FFFFFF", align="center")
        self.p.text(LEFT + 28, self.y + 14.5, text, 12.5, 700, DARK, spacing=0.75, upper=True)
        self.y += 28

    def box(self, x: float, y: float, w: float, h: float) -> None:
        self.p.color(stroke=BOX)
        self.c.setLineWidth(K)
        self.c.roundRect(x * K, (PAGE_H - y - h) * K, w * K, h * K, 10 * K, stroke=1, fill=0)

    def eb(self, x: float, y: float, text: str) -> None:
        self.p.text(x, y, text, 9.5, 600, EB, spacing=0.57, upper=True)


# --------------------------------------------------------------------------- quadros

def _kv_grid(cells: list[tuple[str, str, int]], cols: list[float], width: float) -> list[tuple[float, float, float, str, list[str]]]:
    """Distribui (rótulo, valor, colunas ocupadas) na grade. Devolve (dx, dy, largura, rótulo, linhas) e a altura total no fim."""
    gap_x, gap_y = 12.0, 6.0
    unit = (width - gap_x * (len(cols) - 1)) / sum(cols)
    widths = [c * unit for c in cols]
    out, col, dy, row_h = [], 0, 0.0, 0.0
    for label, value, span in cells:
        span = min(span, len(cols))
        if col + span > len(cols):
            col, dy, row_h = 0, dy + row_h + gap_y, 0.0
        x = sum(widths[:col]) + gap_x * col
        w = sum(widths[col:col + span]) + gap_x * (span - 1)
        lines = _lines(value, 11.5, 500, w)
        out.append((x, dy, w, label, lines))
        row_h = max(row_h, 13 + 15.5 * len(lines))
        col += span
        if col >= len(cols):
            col, dy, row_h = 0, dy + row_h + gap_y, 0.0
    total = dy + row_h if col else dy - gap_y
    out.append((0, total, 0, "", []))
    return out


def _draw_kv(d: _Doc, x: float, y: float, grid: list) -> None:
    for dx, dy, _, label, lines in grid[:-1]:
        d.eb(x + dx, y + dy + 9, label)
        for i, line in enumerate(lines):
            d.p.text(x + dx, y + dy + 24 + i * 15.5, line, 11.5, 500, INK)


def _person_cells(p: dict, cols: int) -> list[tuple[str, str, int]]:
    company = p.get("company")
    cells = [] if company else [("Estado civil", p.get("marital_status") or "", 1)]
    cells.append(("CNPJ" if company else "CPF", p.get("document_label") or "", 1))
    if not company:
        cells.append(("Identidade", p.get("identity") or "", 2 if cols == 2 else 1))
    cells.append(("Sede" if company else "Endereço", p.get("address") or "", 2 if cols == 2 else 1))
    return cells


def _person_height(p: dict, w: float, cols: list[float]) -> tuple[float, list[str], list]:
    name = _lines(p.get("name", ""), 13, 700, w - 24)
    grid = _kv_grid(_person_cells(p, len(cols)), cols, w - 24)
    return 10 + 13 + 4 + 16.5 * len(name) + 6 + grid[-1][1] + 10, name, grid


def _draw_person(d: _Doc, x: float, y: float, w: float, h: float, name: list[str], grid: list) -> None:
    d.box(x, y, w, h)
    d.eb(x + 12, y + 19, "Razão social" if len(grid) and any(g[3] == "CNPJ" for g in grid[:-1]) else "Nome completo")
    for i, line in enumerate(name):
        d.p.text(x + 12, y + 37 + i * 16.5, line, 13, 700, INK)
    _draw_kv(d, x + 12, y + 27 + 16.5 * len(name) + 6, grid)


def _people(d: _Doc, people: list[dict]) -> None:
    per_row = 3 if len(people) >= 3 else max(len(people), 1)
    gap = 10.0
    w = (WIDTH - gap * (per_row - 1)) / per_row
    cols = [1.0, 1.0] if per_row > 1 else [0.8, 1, 1, 2.4]
    for start in range(0, len(people), per_row):
        row = people[start:start + per_row]
        parts = [_person_height(p, w, cols) for p in row]
        h = max(x[0] for x in parts)
        d.need(h)
        for i, (_, name, grid) in enumerate(parts):
            _draw_person(d, LEFT + i * (w + gap), d.y, w, h, name, grid)
        d.y += h + gap
    d.y += 4


def _property(d: _Doc, data: dict) -> None:
    prop = data["property"]
    parcels = prop["parcels"]
    names = [x.get("name") for x in parcels if x.get("name")]
    title = prop["name"] + (f" · {_join(names)}" if names else "")
    cells = [("Nome do imóvel", title, 1), ("Endereço", f"Zona rural · {prop['location']}" if prop["location"] else "Zona rural", 1)]
    if prop["access"]:
        cells.append(("Como chegar", prop["access"], 2))
    grid = _kv_grid(cells, [1.3, 1.0], WIDTH - 24)
    rows = parcels or [{}]
    cols = [("Parcela", 0.7), ("Matrícula", 1.3), ("Livro", 0.5), ("Folha", 0.5), ("Registro", 0.9), ("Cartório", 2.6)]
    unit = (WIDTH - 24) / sum(c for _, c in cols)
    cell_lines = []
    for i, r in enumerate(rows):
        vals = [r.get("name") or f"{i + 1:02d}", r.get("registration") or "-", r.get("book") or "-", r.get("sheet") or "-", r.get("date") or "-", r.get("office") or "-"]
        cell_lines.append([_lines(v, 11, 400, c * unit - 16) for v, (_, c) in zip(vals, cols)])
    table_h = 22 + sum(10 + 14 * max(len(x) for x in r) for r in cell_lines)
    h = 10 + grid[-1][1] + 10 + table_h + 12
    d.need(min(h, BOTTOM - TOP - 80))
    d.box(LEFT, d.y, WIDTH, h)
    _draw_kv(d, LEFT + 12, d.y + 10, grid)
    y = d.y + 10 + grid[-1][1] + 10
    x0 = LEFT + 12
    d.p.rect(x0, y, WIDTH - 24, 22, DARK, radius=7)
    d.p.rect(x0, y + 12, WIDTH - 24, 10, DARK)
    x = x0
    for label, c in cols:
        d.p.text(x + 8, y + 15, label, 10, 600, "#FFFFFF")
        x += c * unit
    y += 22
    for r in cell_lines:
        rh = 10 + 14 * max(len(x) for x in r)
        x = x0
        for lines, (_, c) in zip(r, cols):
            for j, line in enumerate(lines):
                d.p.text(x + 8, y + 16 + j * 14, line, 11, 400, INK)
            x += c * unit
        y += rh
        d.p.line(x0, y, x0 + WIDTH - 24, y, LINE)
    d.y += h + 14


def _price_text(data: dict) -> str:
    kind, price = data["kind"], data["price"]
    if kind == "comodato":
        return "Gratuito até o fim do contrato"
    if kind == "parceria":
        share = price.get("share", "").rstrip("%").strip()
        return f"{share}% da produção para os proprietários" + (f", entregue {price['delivery']}" if price.get("delivery") else "")
    return " · ".join(x for x in (price.get("value"), price.get("payment")) if x)


def _relation(d: _Doc, data: dict, n: int) -> None:
    labels = data["labels"]
    period = f"De {data['start'].strftime('%d/%m/%Y')} até {data['end'].strftime('%d/%m/%Y')}" if data["start"] and data["end"] else "-"
    cells = [
        (f"Exploração pelo {labels[2].lower()}", _join([u.lower() for u in data["uses"]]).capitalize() or "-", 1),
        ("Área total do imóvel", ha_label(data["property"]["total"]), 1),
        ("Área que pode explorar", ha_label(data["area_ha"]), 1),
        ("Benfeitorias e equipamentos cedidos", " · ".join(x.lower() for x in data["improvements"]).capitalize() or "Nenhuma", 3),
        ("Vigência", period, 1), ("Preço" if data["kind"] != "parceria" else "Partilha", _price_text(data), 1),
        ("Local e data da assinatura", f"{place_label(data['sign_place'])}, {long_date(data['sign_date'])}" if data["sign_place"] else long_date(data["sign_date"]), 1),
    ]
    price = data["price"]
    if data["kind"] == "arrendamento":
        cells += [(k, v, 1) for k, v in (("Reajuste", price.get("readjust")), ("Vencimento", price.get("due")), ("Local de pagamento", price.get("place"))) if v]
    grid = _kv_grid(cells, [1, 1, 1], WIDTH - 24)
    h = 10 + grid[-1][1] + 12
    d.need(28 + h)
    d.heading(n, f"Relação entre {labels[1].lower()} e {labels[2].lower()}")
    d.box(LEFT, d.y, WIDTH, h)
    _draw_kv(d, LEFT + 12, d.y + 10, grid)
    d.y += h + 14


# --------------------------------------------------------------------------- cláusulas

def _clauses(data: dict) -> list[tuple[str, list[str]]]:
    kind, labels = data["kind"], data["labels"]
    many = len(data["grantors"]) > 1
    G = (labels[1] if many else labels[3]).upper()
    L = labels[2].upper()
    art = "Os" if many else "O"
    cede = "cedem" if many else "cede"
    dos = "dos" if many else "do"
    hv = data["harvests"]
    safras = (f"das safras {_join(hv)} e da imediatamente seguinte" if hv else "das safras do período do contrato")
    obj = {
        "comodato": f"{art} {G} {cede} ao {L}, de forma gratuita, o imóvel descrito no item 3, para a exploração indicada no item 4.",
        "arrendamento": f"{art} {G} {cede} ao {L} o uso e gozo do imóvel descrito no item 3, para a exploração indicada no item 4, mediante o preço ajustado neste contrato.",
        "parceria": f"{art} {G} {cede} ao {L} o uso do imóvel descrito no item 3, para a exploração indicada no item 4, com a partilha da produção ajustada neste contrato.",
    }[kind]
    out = [("Objeto", [
        obj,
        f"O {L} usará somente a área informada no item 4.",
        f"O {L} tem o consentimento irrestrito e irrevogável {dos} {G} para explorar o imóvel, financiar construções, ampliações, reformas, máquinas, "
        "equipamentos fixos e demais benfeitorias que passem a integrar o imóvel, obter crédito rural e indicar o imóvel como área vinculada à aplicação dos recursos.",
        f"Durante toda a vigência, o {L} pode oferecer em garantia de financiamentos a ele concedidos por instituições financeiras a totalidade da produção {safras}, "
        "obtida com o empreendimento financiado no imóvel, além dos materiais agrários, benfeitorias e semoventes de sua propriedade ali localizados.",
        "O penhor dos produtos dados em garantia em cada safra vale pelo prazo da obrigação garantida, nos termos do artigo 1.439 do Código Civil.",
        "As partes reconhecem o direito da instituição financeira de fiscalizar os empreendimentos financiados e vistoriar os bens vinculados, "
        "que permanecem no imóvel até a liquidação das dívidas, mesmo se o imóvel for vendido.",
    ])]
    price = data["price"]
    if kind == "arrendamento":
        pay = [f"O {L} pagará {dos} {G} {price.get('value') or 'o valor ajustado'}" + (f", {price['payment'][:1].lower()}{price['payment'][1:]}" if price.get("payment") else "") + "."]
        if price.get("due"):
            pay.append(f"O pagamento vence {price['due']}" + (f", em {price['place']}" if price.get("place") else "") + ".")
        elif price.get("place"):
            pay.append(f"O pagamento será feito em {price['place']}.")
        if price.get("readjust"):
            pay.append(f"O valor será reajustado {price['readjust'][:1].lower()}{price['readjust'][1:]}.")
        out.append(("Preço e pagamento", pay))
    elif kind == "parceria":
        share = price.get("share", "").rstrip("%").strip()
        part = [f"Da produção obtida no imóvel, {share}% cabem {'aos' if many else 'ao'} {G} e o restante ao {L}, conforme o artigo 96 da Lei nº 4.504/1964 (Estatuto da Terra)."]
        if price.get("delivery"):
            part.append(f"A parte {dos} {G} será entregue {price['delivery']}.")
        out.append(("Partilha da produção", part))
    resp = [f"O {L} cuidará da área destinada à exploração rural e a preservará como se fosse sua.",
            "Fica assegurada a conservação dos recursos naturais, conforme o artigo 13, incisos II, III, IV, V e VI, do Decreto nº 59.566/1966.",
            "Fica assegurada a proteção social e econômica de quem explora a terra, conforme o artigo 13, inciso VII, do Decreto nº 59.566/1966."]
    if kind == "arrendamento":
        resp.append(f"O {L} pagará o preço nas datas combinadas e não poderá ceder ou subarrendar o imóvel sem o consentimento expresso {dos} {G}.")
    out.append((f"Responsabilidades do {labels[2].lower()}", resp))
    out.append(("Vigência", [
        "O contrato vale pelo prazo informado no item 4.",
        "A renovação da vigência deve ser ajustada por escrito entre as partes.",
        "O contrato termina no fim da vigência ou na forma da lei em vigor.",
        "Ao terminar o contrato, os bens existentes no imóvel devem ser devolvidos de imediato, nas condições em que foram entregues.",
        "O contrato é irrevogável e irretratável para as partes e, no caso de falecimento de qualquer uma delas, obriga os herdeiros e sucessores "
        "ao cumprimento total das cláusulas aqui ajustadas.",
    ]))
    return out


def _rich(d: _Doc, y: float, parts: list[tuple[str, int]], draw: bool = True) -> float:
    size, leading, x = 11.4, 17.1, LEFT
    space = _w(" ", size, 400)
    cx, line = x, 0
    for text, weight in parts:
        for word in text.split():
            ww = _w(word, size, weight)
            if cx > x and cx + ww > RIGHT:
                cx, line = x, line + 1
            if draw:
                d.p.text(cx, y + 12 + line * leading, word, size, weight, INK)
            cx += ww + space
    return (line + 1) * leading


def _write_clauses(d: _Doc, data: dict) -> None:
    clauses = _clauses(data)
    intro = (f"As partes acima nomeadas e qualificadas, que assinam ao final, têm entre si certo e ajustado este contrato de {data['labels'][0].lower()} rural, "
             "nos termos das cláusulas e condições a seguir.")
    h = _rich(d, 0, [(intro, 400)], draw=False)
    d.need(h + 10)
    d.y += _rich(d, d.y, [(intro, 400)]) + 12
    for i, (title, paragraphs) in enumerate(clauses):
        head = f"Cláusula {ORDINAL[i]} · {title}"
        first = _rich(d, 0, [(paragraphs[0], 400)], draw=False)
        d.need(20 + first)
        d.p.text(LEFT, d.y + 12, head, 12, 700, INK, spacing=0.24)
        d.y += 19
        for j, text in enumerate(paragraphs):
            parts = [(text, 400)]
            if j:
                lab = "Parágrafo único." if len(paragraphs) == 2 else f"Parágrafo {PARAGRAPH[j - 1]}."
                parts = [(lab, 600), (text, 400)]
            h = _rich(d, 0, parts, draw=False)
            d.need(h)
            _rich(d, d.y, parts)
            d.y += h + 4
        d.y += 8
    foro = place_label(data["property"]["location"]) or "do imóvel"
    text = f"Fica eleito o foro da Comarca de {foro} para resolver qualquer questão deste contrato, com renúncia a qualquer outro."
    d.need(20 + _rich(d, 0, [(text, 400)], draw=False))
    d.p.text(LEFT, d.y + 12, "Foro", 12, 700, INK, spacing=0.24)
    d.y += 19
    d.y += _rich(d, d.y, [(text, 400)]) + 12


def _signatures(d: _Doc, data: dict) -> None:
    labels = data["labels"]
    close = f"E, por estarem de acordo, as partes assinam este contrato em {len(data['grantors']) + 1} vias, na presença de duas testemunhas."
    where = (f"{place_label(data['sign_place'])}, " if data["sign_place"] else "") + f"{long_date(data['sign_date'])}."
    d.need(17 * 3 + 120)
    d.y += _rich(d, d.y, [(close, 400)]) + 2
    d.y += _rich(d, d.y, [(where, 600)]) + 10

    def doc_label(p: dict) -> str:
        doc = p.get("document_label") or ""
        return f"{'CNPJ' if p.get('company') else 'CPF'} {doc}" if doc else ""

    signers = [(g.get("name", ""), labels[3], doc_label(g)) for g in data["grantors"]] + [(data["lessee"].get("name", ""), labels[2], doc_label(data["lessee"]))]
    gap_x, w = 36.0, (WIDTH - 36) / 2
    row_h = 44 + 36
    for start in range(0, len(signers), 2):
        d.need(row_h)
        d.y += 44
        for i, (name, role, doc) in enumerate(signers[start:start + 2]):
            x = LEFT + i * (w + gap_x)
            d.p.line(x, d.y, x + w, d.y, INK)
            d.p.text(x, d.y + 17, name, 12, 600, INK)
            d.p.text(x, d.y + 31, " · ".join(t for t in (role, doc) if t), 10.5, 400, SUB)
        d.y += 36
    d.need(26 + row_h + 30)
    d.y += 18
    d.eb(LEFT, d.y + 9, "Testemunhas")
    d.y += 40
    wits = (data["witnesses"] + [{}, {}])[:2]
    for i, wt in enumerate(wits):
        x = LEFT + i * (w + gap_x)
        d.p.line(x, d.y, x + w, d.y, INK)
        name = wt.get("name") or "Nome:"
        doc = wt.get("document") or ""
        doc = f"CPF {doc[:3]}.{doc[3:6]}.{doc[6:9]}-{doc[9:]}" if len(doc) == 11 else "CPF:"
        d.p.text(x, d.y + 17, name, 12, 600 if wt.get("name") else 400, INK if wt.get("name") else SUB)
        d.p.text(x, d.y + 31, f"Testemunha · {doc}", 10.5, 400, SUB)
    d.y += 52
    tech = data["company"].get("technician")
    if data["company"].get("name") or tech:
        from app.services.area_company import registry_label

        who = ", ".join(x for x in ((tech or {}).get("name"), ((tech or {}).get("role") or "").lower(), registry_label((tech or {}).get("registry", ""))) if x)
        d.need(16)
        d.p.text(LEFT, d.y + 10, "Elaborado por " + " · ".join(x for x in (data["company"].get("name"), who) if x), 10, 400, SUB)
        d.y += 18


# --------------------------------------------------------------------------- montagem

def build(data: dict) -> bytes:
    _register_fonts()
    pdf, pages = _draw(data, 1)
    return pdf if pages == 1 else _draw(data, pages)[0]


def _draw(data: dict, total: int) -> tuple[bytes, int]:
    labels = data["labels"]
    footer = f"Contrato de {labels[0].lower()} rural · {data['property']['name']}"
    head = {"logo": data.get("logo"), "name": data["company"].get("name", ""), "document": f"CNPJ {data['company']['document']}" if data["company"].get("document") else "",
            "city": data["company"].get("city", "")}
    d = _Doc(total, footer, min(len(data["grantors"]) + 1, 7), head)
    d.title(f"Contrato de {labels[0].lower()} rural")
    many = len(data["grantors"]) > 1
    d.need(28 + 120)
    d.heading(1, f"{labels[1] if many else labels[3]} · proprietário{'s' if many else ''}")
    _people(d, data["grantors"])
    d.need(28 + 100)
    d.heading(2, labels[2])
    _people(d, [data["lessee"]])
    d.need(28 + 140)
    d.heading(3, "Imóvel")
    _property(d, data)
    _relation(d, data, 4)
    _write_clauses(d, data)
    _signatures(d, data)
    return d.finish(), d.page
