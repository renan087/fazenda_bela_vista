"""Laudo da capacidade dos pastos: 3 páginas A4 (resumo, pastos e rebanho, método e referências).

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


def _bar(d: _Laudo, label: str, value: float, top: float, color: str) -> None:
    x0, w = LEFT + 150, WIDTH - 150 - 90
    d.p.text(LEFT, d.y + 13, label, 10.5, 500, INK)
    d.p.rect(x0, d.y + 3, w, 14, "#EEF1ED", radius=5)
    if top > 0 and value > 0:
        d.p.rect(x0, d.y + 3, max(6, w * min(1.0, value / top)), 14, color, radius=5)
    d.p.text(RIGHT, d.y + 14, f"{nf(value)} UA", 10.5, 700, INK, align="right")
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
    c, prop, cl = data["cap"], data["property"], data["client"]
    t, reb = c["total"], c["rebanho"]
    head = {"logo": data.get("logo"), "name": data["company"].get("name", ""), "document": data["company"].get("document", ""), "city": data["company"].get("city", "")}
    d = _Laudo(total, f"Capacidade dos pastos · {prop['name']}", 0, head)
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
    d.p.text(LEFT + 20, d.y + 50, f"O pasto do imóvel tem capacidade para {nf(ua_year)} UA no ano.", 16, 800, "#FFFFFF")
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
    _numbered(d, 3, "Base do estudo.", f"Pastos medidos por análise de imagens de satélite{' em ' + data_uso if data_uso else ''}, capim e estado de cada pasto "
                                           "avaliados pelo responsável técnico, e método de capacidade de suporte da Embrapa (página 3).")

    # 2 · pastos e rebanho
    _new_page(d)
    d.heading(3, "Os pastos do imóvel")
    img = _map(data)
    if img is not None:
        h = WIDTH * img.height / img.width
        d.need(h + 10)
        d.p.image(img, LEFT, d.y, WIDTH, h)
        d.y += h + 12
    rows = [[f"{i + 1}. {p['nome']}", p["capim_nome"], p["estado_nome"], nf(p["ha"], 1), nf(p["r_ano"], 2), nf(p["r_ua"], 1)]
            for i, p in enumerate(_named(c["pastos"]))]
    d.table([("Pasto", 2.2, "left"), ("Capim", 2.6, "left"), ("Estado", 1.1, "left"), ("Área (ha)", 1.1, "right"), ("UA/ha", 0.9, "right"), ("UA no ano", 1.1, "right")],
            rows, ["Total", "", "", nf(area, 1), nf(t["uaha"], 2), nf(ua_year, 1)])
    if any(p["r_tec"] for p in c["pastos"]):
        d.note("Pastos com UA/ha informada pelo responsável técnico depois da visita ao campo.")
    d.heading(4, "Rebanho declarado")
    if reb["linhas"]:
        d.table([("Categoria", 3, "left"), ("Cabeças", 1, "right"), ("Peso médio", 1.2, "right"), ("UA por cabeça", 1.3, "right"), ("UA total", 1.1, "right")],
                [[h["t"], nf(h["q"]), f"{nf(h['kg'])} kg", nf(h["ua"], 2), nf(h["tot"], 2)] for h in reb["linhas"]],
                ["Total", nf(reb["cabecas"]), "", "", nf(reb["ua"], 2)])
        d.note("UA de cada categoria = peso médio ÷ 450 kg [2].")
    else:
        d.note("Nenhum animal declarado na relação de semoventes deste imóvel.")
    n = 5
    if data.get("producoes"):
        _productions(d, c, ua_year)
        n = 6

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
    d.need(60)
    d.p.rect(LEFT, d.y, WIDTH, 50, "#FFF6E5", radius=10)
    for i, line in enumerate(_lines("Natureza do resultado. Estimativa técnica com base em produções de referência e na avaliação de campo. "
                                    "Pode variar com o regime de chuvas e o manejo do pasto.", 10, 400, WIDTH - 28)[:2]):
        d.p.text(LEFT + 14, d.y + 20 + i * 15, line, 10, 600 if i == 0 else 400, "#7A5200")
    d.y += 64
    d.heading(n + 1, "Referências")
    for r in REFERENCES:
        d.para(r, 9.5, SUB, gap=2)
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
    pdf = d.finish()
    return pdf, d.page


def _productions(d: _Laudo, c: dict, ua_year: float) -> None:
    """Quadro das produções do ano que usam o pasto do imóvel (área e UA gravadas em cada produção)."""
    P = c["producoes"]
    d.need(120)
    d.heading(5, f"Produções de {P['ano']} neste imóvel")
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
