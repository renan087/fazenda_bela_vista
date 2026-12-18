"""Laudo da capacidade de apascentamento: 3 páginas A4 (resumo, pastos e rebanho, método e referências).
Com o método de lotação por sistema de exploração, as mesmas 3 páginas saem em hectares (_draw_stocking).

Mostra só a capacidade do ano: as contas de águas e seca, silagem e reserva ficam na tela do SiSGeo. O laudo é da empresa
de assistência técnica e não cita banco, agente financeiro nem simulador.
"""

from __future__ import annotations

from typing import Any

from app.services.area_cession_pdf import DARK, INK, LEFT, LINE, RIGHT, SUB, WIDTH, _lines, long_date
from app.services.area_pasture import REFERENCES, nf
from app.services.area_report import _register_fonts
from app.services.area_valuation_pdf import SOFT, _Laudo

GREEN, LIGHT, OK_BG = "#5E8F4B", "#9BCB6B", "#E6F4E2"
DOTS = ["#446A36", "#D18A00", "#1F5FA8", "#8E3B7E", "#B42318", "#7A5C2E"]


def build(data: dict) -> bytes:
    _register_fonts()
    pdf, pages = _draw(data, 3)
    if pages != 3:
        pdf, _ = _draw(data, pages)
    return pdf


def _new_page(d: _Laudo) -> None:
    d.foot()
    d.c.showPage()
    d.page += 1
    d._top()


def _kpis(d: _Laudo, items: list[tuple[str, str, str]]) -> None:
    w = (WIDTH - 2 * 12) / 3
    h = 76
    for i, (k, v, s) in enumerate(items):
        x = LEFT + i * (w + 12)
        d.box(x, d.y, w, h)
        d.eb(x + 14, d.y + 22, k)
        d.p.text(x + 14, d.y + 50, v, 19, 800, INK)
        d.p.text(x + 14, d.y + 66, s, 10, 400, SUB)
    d.y += h + 16


def _bar(d: _Laudo, label: str, value: float, top: float, color: str, unit: str = "UA") -> None:
    x0, w = LEFT + 150, WIDTH - 150 - 90
    d.p.text(LEFT, d.y + 13, label, 10.5, 500, INK)
    d.p.rect(x0, d.y + 3, w, 14, "#EEF1ED", radius=5)
    if top > 0 and value > 0:
        d.p.rect(x0, d.y + 3, max(6, w * min(1.0, value / top)), 14, color, radius=5)
    d.p.text(RIGHT, d.y + 14, f"{nf(value, 1)} ha" if unit == "ha" else f"{nf(value)} UA", 10.5, 700, INK, align="right")
    d.y += 26


def _numbered(d: _Laudo, n: int, strong: str, rest: str) -> None:
    lines = _lines(f"{strong} {rest}", 10.5, 400, WIDTH - 34)
    h = len(lines) * 16 + 6
    d.need(h)
    d.p.rect(LEFT, d.y, 20, 20, SOFT, radius=6)
    d.p.text(LEFT + 10, d.y + 14, str(n), 10.5, 700, DARK, align="center")
    for i, line in enumerate(lines):
        if i == 0 and line.startswith(strong):
            d.p.text(LEFT + 32, d.y + 14, strong, 10.5, 700, INK)
            from app.services.area_cession_pdf import _w

            d.p.text(LEFT + 32 + _w(strong + " ", 10.5, 700), d.y + 14, line[len(strong):].strip(), 10.5, 400, INK)
        else:
            d.p.text(LEFT + 32, d.y + 14 + i * 16, line, 10.5, 400, INK)
    d.y += h + 4


def _map(data: dict) -> Any:
    from app.services.area_report import render_map

    uso = data.get("uso") or {}
    if not data.get("geometry") or not uso.get("overlays"):
        return None
    try:
        img, _, _ = render_map(data["geometry"], 1400, 760, overlays=uso["overlays"], overlay_bounds=uso.get("overlay_bounds"), fetcher=data.get("fetcher"))
        return img
    except Exception:
        return None


def _draw(data: dict, total: int) -> tuple[bytes, int]:
    if data["cap"].get("metodo") == "tab":
        return _draw_stocking(data, total)
    c, prop, cl = data["cap"], data["property"], data["client"]
    t, reb = c["total"], c["rebanho"]
    head = {"logo": data.get("logo"), "name": data["company"].get("name", ""), "document": data["company"].get("document", ""), "city": data["company"].get("city", ""),
            "number": data.get("number", ""), "contact": data.get("contact", "")}
    d = _Laudo(total, f"Capacidade de apascentamento · {prop['name']}", 0, head)
    ua_year, area = t["ano"], t["area"]
    use = (reb["ua"] / ua_year * 100) if ua_year else 0.0
    spare = ua_year - reb["ua"]

    # 1 · resumo
    d.title("Capacidade de apascentamento")
    d.p.text(LEFT, d.y + 2, f"Quantos animais o pasto do imóvel sustenta no ano · emitido em {data['issued'].strftime('%d/%m/%Y')}", 10.5, 400, SUB)
    d.y += 18
    d.kv([("Cliente", cl["name"], 2), ("CPF ou CNPJ", cl.get("document", ""), 1), ("Imóvel", prop["name"], 2), ("Município", prop.get("location", ""), 1),
          ("Matrícula(s)", prop.get("registration", ""), 1), ("Área de pasto", f"{nf(area, 1)} ha", 1), ("Data do estudo", long_date(data["issued"]), 1)])
    d.need(96)
    d.p.rect(LEFT, d.y, WIDTH, 84, DARK, radius=12)
    d.p.text(LEFT + 20, d.y + 24, "CONCLUSÃO", 9.5, 600, "#C9DDBF", spacing=0.6)
    d.p.text(LEFT + 20, d.y + 50, f"O {'imóvel' if t.get('apoio') else 'pasto do imóvel'} tem capacidade para {nf(ua_year)} UA no ano.", 16, 800, "#FFFFFF")
    d.p.text(LEFT + 20, d.y + 70, f"São {nf(t['uaha'], 2)} UA por hectare em {nf(area, 1)} ha de pasto. Uma UA é um animal de 450 kg de peso vivo.", 10.5, 400, "#DDE8D6")
    d.y += 100
    d.need(92)
    _kpis(d, [("Capacidade no ano", f"{nf(ua_year)} UA", f"{nf(t['uaha'], 2)} UA/ha"), ("Rebanho declarado", f"{nf(reb['ua'])} UA", f"{nf(reb['cabecas'])} cabeças"),
              ("Uso da capacidade", f"{nf(use)}%", f"comporta mais {nf(max(0, spare))} UA" if spare >= 0 else f"passa {nf(-spare)} UA")])
    d.need(90)
    d.heading(1, "Rebanho declarado e capacidade do pasto")
    d.need(60)
    top = max(ua_year, reb["ua"])
    _bar(d, "Capacidade", ua_year, top, GREEN)
    _bar(d, "Rebanho declarado", reb["ua"], top, LIGHT)
    d.y += 8
    d.heading(2, "Parecer")
    cria = next((g for g in c["cabe"] if g["t"] == "Cria"), None)
    if spare >= 0:
        _numbered(d, 1, "O rebanho declarado cabe no pasto do imóvel.", f"Ele usa {nf(use)}% da capacidade de {nf(ua_year)} UA no ano.")
        extra = f", o equivalente a {cria['ano']} matrizes com as crias que elas geram no ano" if cria and cria["ano"] > 0 else ""
        _numbered(d, 2, "Há espaço para crescer." if spare >= 1 else "O pasto está no limite.", f"O pasto comporta mais {nf(spare)} UA{extra}.")
    else:
        _numbered(d, 1, "O rebanho declarado passa da capacidade do pasto.", f"Ele pede {nf(reb['ua'])} UA e o pasto sustenta {nf(ua_year)} UA no ano.")
        _numbered(d, 2, "É preciso ajustar.", f"Reduzir {nf(-spare)} UA, alimentar parte do rebanho no cocho ou melhorar os pastos.")
    data_uso = c["analise"].get("data") or ""
    pastos, metodo = _parts(data)
    _numbered(d, 3, "Base do estudo.", f"Pastos medidos por análise de imagens de satélite{' em ' + data_uso if data_uso else ''}, capim e estado de cada pasto "
                                           "avaliados pelo responsável técnico, e método de capacidade de suporte da Embrapa" + (" (página 3)." if pastos and metodo else "."))
    _closing(d, data)

    # 2 · pastos e rebanho
    _new_page(d)
    n = 3
    if pastos:
        _pastures_first(d, data, c, area, t, ua_year)
        n = 4
    d.heading(n, "Rebanho declarado")
    if reb["linhas"]:
        d.table([("Categoria", 3, "left"), ("Cabeças", 1, "right"), ("Peso médio", 1.2, "right"), ("UA por cabeça", 1.3, "right"), ("UA total", 1.1, "right")],
                [[h["t"], nf(h["q"]), f"{nf(h['kg'])} kg", nf(h["ua"], 2), nf(h["tot"], 2)] for h in reb["linhas"]],
                ["Total", nf(reb["cabecas"]), "", "", nf(reb["ua"], 2)])
        d.note("UA de cada categoria = peso médio ÷ 450 kg [2].")
    else:
        d.note("Nenhum animal declarado na relação de semoventes deste imóvel.")
    n += 1
    if data.get("producoes"):
        _productions(d, c, ua_year, n)
        n += 1
    if metodo:
        _method_first(d, c, n)
    _sign_first(d, data)
    pdf = d.finish()
    return pdf, d.page


def _pastures_first(d: _Laudo, data: dict, c: dict, area: float, t: dict, ua_year: float) -> None:
    d.heading(3, "Os pastos do imóvel")
    img = _map(data)
    if img is not None:
        h = WIDTH * img.height / img.width
        d.need(h + 10)
        d.p.image(img, LEFT, d.y, WIDTH, h)
        d.y += h + 12
    rows = [[f"{i + 1}. {p['nome']}", p["capim_nome"], p["estado_nome"], nf(p["ha"], 1), nf(p["r_ano"], 2), nf(p["r_ua"], 1)]
            for i, p in enumerate(_named(c["pastos"]))]
    apoio = c.get("apoio") or []
    d.table([("Pasto", 2.2, "left"), ("Capim", 2.6, "left"), ("Estado", 1.1, "left"), ("Área (ha)", 1.1, "right"), ("UA/ha", 0.9, "right"), ("UA no ano", 1.1, "right")],
            rows, ["Total", "", "", nf(area, 1), nf(t["uaha"], 2), nf(t.get("pasto", ua_year) if apoio else ua_year, 1)])
    if any(p["r_tec"] for p in c["pastos"]):
        d.note("Pastos com UA/ha informada pelo responsável técnico depois da visita ao campo.")
    if apoio:  # lavoura da avaliação do imóvel cortada ou ensilada para o gado
        seca = c["ctx"]["seca"]
        d.table([("Forragem de apoio", 2.6, "left"), ("Cultura", 2.2, "left"), ("Área (ha)", 1.1, "right"), ("t MS/ha", 1.0, "right"), ("UA na seca", 1.2, "right"), ("UA no ano", 1.1, "right")],
                [[a["nome"], a["forr_nome"], nf(a["ha"], 2), "técnico" if a.get("tec") else nf(a["t_ha"]), nf(a["ua_se"], 1), "só na seca" if a.get("seca", True) else nf(a["ua"], 1)] for a in apoio],
                ["Total", "", nf(t["apoio_ha"], 2), "", nf(t["apoio_se"], 1), nf(t["apoio"], 1)])
        so_seca = all(a.get("seca", True) for a in apoio)
        uso = f"usada só na seca ({nf(seca)} dias)" if so_seca else ("dada como complemento o ano todo" if not any(a.get("seca", True) for a in apoio)
                                                                     else f"usada só na seca ({nf(seca)} dias) ou como complemento o ano todo, como indicado")
        d.note(f"Forragem cortada, ensilada ou dada no cocho, {uso}, com 80% aproveitado. A usada só na seca reforça a seca e não soma no ano. "
               f"Capacidade total no ano: {nf(ua_year, 1)} UA.")


def _method_first(d: _Laudo, c: dict, n: int) -> None:
    # 3 · método e referências
    _new_page(d)
    ctx = c["ctx"]
    d.heading(n, "Método")
    d.para("A capacidade de suporte é a forragem que o gado aproveita no ano dividida pelo consumo de uma UA no mesmo período [1][2]. "
           "A produção de cada capim vem da literatura técnica [4][5][6], ajustada à chuva do município e ao estado do pasto avaliado em campo.", 10.5)
    d.need(40)
    d.p.text((LEFT + RIGHT) / 2, d.y + 20, "CS = (P × EP) ÷ (C × 365)", 15, 700, DARK, align="center")
    d.y += 36
    d.table([("Termo", 0.8, "left"), ("Significado", 4, "left"), ("Valor", 1.6, "right")], [
        ["CS", "Capacidade de suporte", "UA/ha no ano"],
        ["P", "Produção do capim, em matéria seca [4][5][6]", "kg/ha no ano"],
        ["EP", "Parte do capim que o gado aproveita [1]", f"{nf(ctx['ep'] * 100)}%"],
        ["C", f"Consumo de 1 UA: {nf(ctx['pc'] * 100, 1)}% de 450 kg [2][3]", f"{nf(450 * ctx['pc'], 2)} kg/dia"],
    ])
    clima = c["clima"]
    if clima.get("tem"):
        d.note(f"Chuva média do imóvel: {nf(clima['chuva'])} mm por ano (TerraClimate, {clima.get('periodo', '1991 a 2020')}). "
               f"Quando a chuva é menor do que o capim pede, a produção cai na mesma proporção. Teto do sistema na região: {nf(ctx['teto'], 1)} UA/ha.")
    d.y += 8
    d.heading(n + 1, "Referências")
    for r in REFERENCES:
        d.para(r, 9.5, SUB, gap=2)


def _sign_first(d: _Laudo, data: dict) -> None:
    tech = data.get("technician") or {}
    d.need(100)
    d.y += 44
    half = (WIDTH - 40) / 2
    for i, (name, sub) in enumerate([(tech.get("name") or "Responsável técnico", " · ".join(x for x in (tech.get("title", ""), tech.get("council", "")) if x)),
                                     (data["company"].get("name") or "Empresa de assistência técnica", data["company"].get("document", ""))]):
        x = LEFT + i * (half + 40)
        d.p.line(x, d.y, x + half, d.y, "#9AA59E")
        d.p.text(x + half / 2, d.y + 16, name, 11, 600, INK, align="center")
        if sub:
            d.p.text(x + half / 2, d.y + 31, sub, 9.5, 400, SUB, align="center")
    d.y += 40


def _parts(data: dict) -> tuple[bool, bool]:
    """Partes do modelo (aba Laudos das Configurações): os pastos do imóvel e o método com as referências."""
    partes = data.get("partes") or {}
    return partes.get("pastos", True), partes.get("metodo", True)


def _closing(d: _Laudo, data: dict) -> None:
    """Texto final do parecer, escrito no modelo da empresa."""
    if data.get("texto_final"):
        d.para(data["texto_final"], 10.5)


def _productions(d: _Laudo, c: dict, ua_year: float, num: int = 5) -> None:
    """Quadro das produções do ano que usam o pasto do imóvel (área e UA gravadas em cada produção)."""
    P = c["producoes"]
    d.need(120)
    d.heading(num, f"Produções de {P['ano']} neste imóvel")
    d.table([("Produção", 2.6, "left"), ("Planilha", 1.7, "left"), ("Quantidade", 1.3, "right"), ("Cabeças", 0.9, "right"), ("Área (ha)", 1, "right"), ("UA", 0.8, "right")],
            [[x["t"], x["planilha"], f"{nf(x['qtd'])} {x['un'] if x['qtd'] == 1 else x['uns']}", nf(x["cab"]), nf(x["ha"], 1), nf(x["ua"], 1)] for x in P["linhas"]],
            ["Total", "", "", nf(P["cabecas"]), nf(P["ha"], 1), nf(P["ua"], 1)])
    use = (P["ua"] / ua_year * 100) if ua_year else 0.0
    if P["ua"] <= ua_year + 0.5:
        d.note(f"As produções de {P['ano']} usam {nf(use)}% da capacidade do pasto ({nf(P['ua'])} de {nf(ua_year)} UA no ano). "
               "UA de cada produção pela evolução do rebanho da sua planilha.")
    else:
        d.note(f"As produções de {P['ano']} pedem {nf(P['ua'])} UA e o pasto sustenta {nf(ua_year)} UA no ano: passam {nf(P['ua'] - ua_year)} UA.")


def _named(pastos: list[dict]) -> list[dict]:
    from app.services.area_pasture import CAPINS, STATES

    return [{**p, "capim_nome": CAPINS[p["cap"]][0], "estado_nome": STATES[p["est"]][0].capitalize()} for p in pastos]


# ---------------------------------------------------------------- método da lotação por sistema de exploração (em hectares)
# O laudo não cita a "tabela" da empresa: fala em lotação de referência e índices de referência.
SYSTEMS = [("ext", "Extensivo"), ("semi", "Semi-intensivo"), ("int", "Intensivo")]
STOCK_REFS = [REFERENCES[1].replace("[2]", "[1]"), REFERENCES[0].replace("[1]", "[2]")]


def _grid(d: _Laudo, cols: list[tuple[str, float, str]], rows: list[list[str]], foot: list[list[str]] | None = None,
          mark: list[int | None] | None = None, size: float = 10) -> None:
    """Quadro com destaque verde numa célula por linha (o sistema da produção) e rodapé de várias linhas (total e pasto livre)."""
    from app.services.area_report import _fit_text

    unit = WIDTH / sum(w for _, w, _ in cols)
    xs, x = [], LEFT
    for _, w, _ in cols:
        xs.append(x)
        x += w * unit
    row_h = size * 2.4

    def line(vals: list[str], weight: int, color: str, bg: str | None = None, hl: int | None = None) -> None:
        if bg:
            d.p.rect(LEFT, d.y, WIDTH, row_h, bg)
        if hl is not None:
            d.p.rect(xs[hl], d.y, cols[hl][1] * unit, row_h, "#EEF3EB")
        for i, t in enumerate(vals):
            w, align = cols[i][1] * unit, cols[i][2]
            bold = hl == i
            t = _fit_text(t, size, 700 if bold else weight, w - 14)
            y = d.y + row_h / 2 + size * 0.35
            c = DARK if bold else color
            if align == "right":
                d.p.text(xs[i] + w - 7, y, t, size, 700 if bold else weight, c, align="right")
            else:
                d.p.text(xs[i] + 7, y, t, size, 700 if bold else weight, c)
        d.y += row_h

    d.need(row_h * (2 + min(len(rows), 3)))
    line([t for t, _, _ in cols], 600, SUB, SOFT)
    for i, r in enumerate(rows):
        d.need(row_h)
        line(r, 400, INK, hl=(mark[i] if mark else None))
        d.p.line(LEFT, d.y, RIGHT, d.y, LINE)
    for j, f in enumerate(foot or []):
        d.need(row_h)
        line(f, 700, DARK if j else INK, "#EEF3EB" if j else SOFT)
    d.y += 12


def _draw_stocking(data: dict, total: int) -> tuple[bytes, int]:
    c, prop, cl = data["cap"], data["property"], data["client"]
    T, P = c["tabela"], c["producoes"]
    head = {"logo": data.get("logo"), "name": data["company"].get("name", ""), "document": data["company"].get("document", ""), "city": data["company"].get("city", ""),
            "number": data.get("number", ""), "contact": data.get("contact", "")}
    d = _Laudo(total, f"Capacidade de apascentamento · {prop['name']}", 0, head)
    area, occ, free = T["area"], T["ha"], T["livre"]
    ano = P["ano"]
    sit = "obtida" if int(ano) < data["issued"].year else "prevista"
    n = len(T["linhas"])
    data_uso = c["analise"].get("data") or ""

    # 1 · resumo
    d.title("Capacidade de apascentamento")
    d.p.text(LEFT, d.y + 2, f"Quanto pasto as produções do imóvel ocupam no ano · emitido em {data['issued'].strftime('%d/%m/%Y')}", 10.5, 400, SUB)
    d.y += 18
    d.kv([("Cliente", cl["name"], 2), ("CPF ou CNPJ", cl.get("document", ""), 1), ("Imóvel", prop["name"], 2), ("Município", prop.get("location", ""), 1),
          ("Matrícula(s)", prop.get("registration", ""), 1), ("Área de pasto", f"{nf(area, 1)} ha", 1), ("Ano das produções", f"{ano} · {sit}", 1),
          ("Método", "Lotação por sistema de exploração", 2), ("Data do estudo", long_date(data["issued"]), 1)])
    d.need(96)
    d.p.rect(LEFT, d.y, WIDTH, 84, DARK, radius=12)
    d.p.text(LEFT + 20, d.y + 24, "CONCLUSÃO", 9.5, 600, "#C9DDBF", spacing=0.6)
    if not n:
        big, small = f"Nenhuma produção de {ano} ocupa o pasto do imóvel.", f"Os {nf(area, 1)} ha de pasto estão livres para as produções do cliente."
    elif T["falta"] > 0:
        big = f"As produções de {ano} pedem {nf(occ, 1)} ha e o imóvel tem {nf(area, 1)} ha de pasto."
        small = f"Faltam {nf(T['falta'], 1)} ha de pasto. A área considera as cabeças, o rebanho que acompanha cada uma e a lotação do sistema."
    else:
        big = f"As produções de {ano} ocupam {nf(occ, 1)} ha dos {nf(area, 1)} ha de pasto do imóvel."
        small = f"Ficam {nf(free, 1)} ha de pasto livre. A área considera as cabeças, o rebanho que acompanha cada uma e a lotação do sistema."
    for size in (16, 15, 14, 13):
        if len(_lines(big, size, 800, WIDTH - 40)) == 1:
            break
    d.p.text(LEFT + 20, d.y + 50, _lines(big, size, 800, WIDTH - 40)[0], size, 800, "#FFFFFF")
    d.p.text(LEFT + 20, d.y + 70, _lines(small, 10.5, 400, WIDTH - 40)[0], 10.5, 400, "#DDE8D6")
    d.y += 100
    d.need(92)
    _kpis(d, [("Pasto do imóvel", f"{nf(area, 1)} ha", "da análise de uso do solo"),
              ("Ocupado pelas produções", f"{nf(occ, 1)} ha", f"{n} {'produção' if n == 1 else 'produções'} · {nf(T['pct'])}% do pasto"),
              ("Pasto livre" if T["falta"] <= 0 else "Falta de pasto", f"{nf(free if T['falta'] <= 0 else T['falta'], 1)} ha",
               "para outras produções" if T["falta"] <= 0 else "para as produções do ano")])
    d.need(90)
    d.heading(1, "Pasto do imóvel e pasto ocupado")
    d.need(60)
    top = max(area, occ)
    _bar(d, "Pasto do imóvel", area, top, GREEN, "ha")
    _bar(d, "Ocupado pelas produções", occ, top, LIGHT, "ha")
    d.y += 8
    d.heading(2, "Parecer")
    if not n:
        _numbered(d, 1, "Nenhuma produção usa o pasto do imóvel.", f"Não há produção de {ano} cadastrada para este imóvel.")
    elif T["falta"] > 0:
        _numbered(d, 1, "As produções passam do pasto do imóvel.", f"Elas pedem {nf(occ, 1)} ha e o imóvel tem {nf(area, 1)} ha de pasto.")
        _numbered(d, 2, "É preciso ajustar.", f"Reduzir o rebanho, levar parte da produção para outro imóvel ou mudar o sistema de exploração para liberar {nf(T['falta'], 1)} ha.")
    else:
        _numbered(d, 1, f"As produções cabem no pasto do imóvel.", f"Elas ocupam {nf(T['pct'])}% dos {nf(area, 1)} ha de pasto.")
        vacas = int(free / T["cria_ha"]) if T.get("cria_ha") else 0
        if free >= 1 and vacas:
            _numbered(d, 2, "Há espaço para crescer.", f"Os {nf(free, 1)} ha livres comportam mais {vacas} vacas de cria no sistema extensivo ({nf(T['cria_ha'], 2)} ha por vaca).")
        else:
            _numbered(d, 2, "O pasto está no limite.", "As produções do ano ocupam praticamente todo o pasto do imóvel.")
    pastos, metodo = _parts(data)
    _numbered(d, 3 if n else 2, "Base do estudo.", f"Pastos medidos por análise de imagens de satélite{' em ' + data_uso if data_uso else ''} e área de cada produção "
                                           "calculada pela lotação de referência do seu sistema de exploração" + (" (página 3)." if pastos and metodo else "."))
    _closing(d, data)

    # 2 · pastos e quadro em hectares
    _new_page(d)
    k = 3
    if pastos:
        d.heading(k, "Os pastos do imóvel")
        k += 1
        img = _map(data)
        if img is not None:
            h = WIDTH * img.height / img.width
            d.need(h + 10)
            d.p.image(img, LEFT, d.y, WIDTH, h)
            d.y += h + 12
        d.table([("Pasto", 2.4, "left"), ("Capim", 2.8, "left"), ("Estado", 1.2, "left"), ("Área (ha)", 1.1, "right"), ("Do pasto", 1, "right")],
                [[f"{i + 1}. {p['nome']}", p["capim_nome"], p["estado_nome"], nf(p["ha"], 1), f"{nf(p['ha'] / area * 100 if area else 0)}%"]
                 for i, p in enumerate(_named(c["pastos"]))], ["Total", "", "", nf(area, 1), "100%"])
    d.heading(k, f"Quadro em hectares · produções de {ano}")
    k += 1
    if n:
        foot = [["Total ocupado pelas produções", "", "", "", "", "", nf(occ, 1)]]
        foot.append([f"Pasto livre ({nf(area, 1)} − {nf(occ, 1)} ha)", "", "", "", "", "", nf(free, 1)] if T["falta"] <= 0
                    else [f"Falta de pasto ({nf(occ, 1)} − {nf(area, 1)} ha)", "", "", "", "", "", nf(T["falta"], 1)])
        _grid(d, [("Produção", 2.5, "left"), ("Sistema", 1.4, "left"), ("Cabeças", 1.2, "right"), ("UA por cabeça", 1.25, "right"), ("UA/ha", 0.8, "right"),
                  ("ha por cabeça", 1.2, "right"), ("Pasto que ocupa (ha)", 1.65, "right")],
              [[r["t"], r["sistema"], f"{nf(r['qtd'])} {r['un'] if r['qtd'] == 1 else r['uns']}", nf(r["ua"], 2), nf(r["uaha"], 1), nf(r["ha_cab"], 2), nf(r["ha"], 1)]
               for r in T["linhas"]], foot)
        d.note("Pasto que ocupa = cabeças × ha por cabeça. ha por cabeça = UA por cabeça ÷ UA/ha do sistema, arredondada para cima de 0,05 em 0,05."
               + (" Produção dividida entre imóveis: entra só a parte das cabeças que fica neste imóvel." if any(r["outros"] for r in T["linhas"]) else ""))
    else:
        d.note(f"Nenhuma produção de {ano} cadastrada para este imóvel.")

    if metodo:
        _method_stocking(d, T, n, k)
    _sign_first(d, data)
    pdf = d.finish()
    return pdf, d.page


def _method_stocking(d: _Laudo, T: dict, n: int, num: int) -> None:
    # 3 · método e referências
    _new_page(d)
    d.heading(num, "Método")
    d.para("A área de pasto de cada produção é calculada pela lotação de referência do seu sistema de exploração [1][2]. Cada unidade da produção, "
           "como a vaca com o bezerro ou o boi magro, equivale a um número de UA. Cada hectare de pasto sustenta um número de UA, que cresce do "
           "sistema extensivo ao intensivo. Uma UA é um animal de 450 kg de peso vivo.", 10.5)
    d.need(40)
    d.p.text((LEFT + RIGHT) / 2, d.y + 20, "Área = cabeças × (UA por cabeça ÷ UA/ha)", 15, 700, DARK, align="center")
    d.y += 36
    if n:
        seen, rows, mark = set(), [], []
        for r in T["linhas"]:
            key = (r["forma"], r["sis"])
            if key in seen:
                continue
            seen.add(key)
            rows.append([r["t"], nf(r["ua"], 2)] + [nf(r["uahas"].get(k, 0), 1) for k, _ in SYSTEMS])
            mark.append(2 + [k for k, _ in SYSTEMS].index(r["sis"]) if r["sis"] in dict(SYSTEMS) else None)
        d.para("Índices de referência usados neste laudo", 10.5, INK, 600, gap=2)
        _grid(d, [("Forma de exploração", 2.6, "left"), ("UA por cabeça", 1.3, "right")] + [(t, 1.2, "right") for _, t in SYSTEMS], rows, mark=mark)
        d.note("UA/ha que o pasto sustenta em cada sistema. Em destaque, o sistema de exploração de cada produção.")
    d.heading(num + 1, "Referências")
    for r in STOCK_REFS:
        d.para(r, 9.5, SUB, gap=2)

