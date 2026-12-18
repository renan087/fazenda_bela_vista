"""PDF do laudo da produção agropecuária (A4 retrato).

Seções 1 a 8: o modelo de cadastro da produção, completo. Da seção 9 em diante: estudos técnicos da empresa, escolhidos pelo
técnico (resumo, mapa e pastos, rebanho, receita e custos, cadastro de semoventes) e o método, que sempre sai.
Não cita banco, agente financeiro nem sistema de terceiros.
"""

from __future__ import annotations

from typing import Any

from app.services.area_cession_pdf import DARK, INK, LEFT, SUB, WIDTH, _lines
from app.services.area_production import brl, nf
from app.services.area_report import _register_fonts
from app.services.area_valuation_pdf import _Laudo

DASH = "—"


def build(data: dict) -> bytes:
    _register_fonts()
    pdf, pages = _draw(data, 4)
    if pages != 4:
        pdf, _ = _draw(data, pages)
    return pdf


def _v(value: Any) -> str:
    text = str(value or "").strip()
    return text or DASH


def _new_page(d: _Laudo) -> None:
    d.foot()
    d.c.showPage()
    d.page += 1
    d._top()


def _kpis(d: _Laudo, items: list[tuple[str, str, str, str]]) -> None:
    gap = 10
    w = (WIDTH - gap * (len(items) - 1)) / len(items)
    d.need(70)
    for i, (label, value, sub, color) in enumerate(items):
        x = LEFT + i * (w + gap)
        d.box(x, d.y, w, 62)
        d.p.text(x + 12, d.y + 18, label, 8.5, 600, SUB, spacing=0.5, upper=True)
        d.p.text(x + 12, d.y + 38, value, 14, 800, color)
        d.p.text(x + 12, d.y + 53, sub, 9, 400, SUB)
    d.y += 74


def _signatures(d: _Laudo, left: tuple[str, str], right: tuple[str, str]) -> None:
    d.need(90)
    d.y += 44
    half = (WIDTH - 40) / 2
    for i, (name, sub) in enumerate((left, right)):
        x = LEFT + i * (half + 40)
        d.p.line(x, d.y, x + half, d.y, "#9AA59E")
        d.p.text(x + half / 2, d.y + 16, name, 11, 600, INK, align="center")
        if sub:
            d.p.text(x + half / 2, d.y + 31, sub, 9.5, 400, SUB, align="center")
    d.y += 44


def _maps(d: _Laudo, props: list[dict]) -> bool:
    from app.services.area_report import render_map

    drawn = False
    for p in props:
        uso = p.get("uso") or {}
        if not p.get("geometry"):
            continue
        try:
            img, _, _ = render_map(p["geometry"], 1400, 620, overlays=uso.get("overlays"), overlay_bounds=uso.get("overlay_bounds"))
        except Exception:
            continue
        h = WIDTH * img.height / img.width
        d.need(h + 30)
        d.p.text(LEFT, d.y + 11, p["t"], 10.5, 700, INK)
        d.y += 18
        d.p.image(img, LEFT, d.y, WIDTH, h)
        d.y += h + 10
        drawn = True
    return drawn


def _draw(data: dict, total: int) -> tuple[bytes, int]:
    c, form, dd, calc, sim = data["client"], data["form"], data["d"], data["calc"], data["sim"]
    co, rt = data["company"], data["rt"]
    head = {"logo": data.get("logo"), "name": co.get("name", ""), "document": co.get("document", ""), "city": co.get("city", ""),
            "number": data.get("number", ""), "contact": data.get("contact", "")}
    d = _Laudo(total, f"Produção agropecuária · {c['name']} · {form.title} {data['year']}", 0, head)
    leite = form.activity == "leite"
    sit = "obtida" if data["closed"] else "prevista"
    n, unit, units = data["n"], data["unit"], data["units"]
    qty = f"{nf(n)} {unit if n == 1 else units}"
    unit_cost = "matriz" if unit == "vaca" else unit

    d.title("Laudo de produção agropecuária")
    d.p.text(LEFT, d.y + 2, f"Cadastro da produção agropecuária — {data['activity']} · emitido em {data['issued'].strftime('%d/%m/%Y')}", 10.5, 400, SUB)
    d.y += 18

    # 1 a 4 · modelo da instituição
    d.heading(1, "Dados do cliente")
    d.kv([("Nome / razão social", c["name"], 2), ("CPF/CNPJ", _v(c["document"]), 1), ("Município", _v(c["mun"]), 2), ("UF", _v(c["uf"]), 1)])
    d.heading(2, "Informações gerais da produção")
    sistema = f"{'Bovinocultura de leite' if leite else 'Bovinocultura de corte'} · {form.title.lower()} · {data['tech'].lower()} tecnologia"
    d.kv([("Atividade agropecuária", data["activity"], 1), ("Produto / atividade principal", "Bovinocultura de leite" if leite else "Bovinocultura de corte", 2),
          ("Sistema de produção", sistema, 2), ("Ano base", f"{data['year']} ({sit})", 1),
          ("Participação no empreendimento", nf(dd["part"], 2) + "%", 1), ("Origem", _v(data["origin"]), 2)])
    d.heading(3, "Características da produção")
    price_prev, price_obt = (DASH + " (produção obtida)", data["price"]) if data["closed"] else (data["price"], DASH + " (produção prevista)")
    prod_prev, prod_obt = (DASH + " (produção obtida)", data["prod"]) if data["closed"] else (data["prod"], DASH + " (produção prevista)")
    area = sum(p["ha"] for p in data["props"])
    heads = round(data["ev"]["heads"])
    if leite:
        d.kv([("Fase de exploração", "Indeterminado", 1), ("Tecnologia", data["tech"], 1), ("Sistema de exploração", data["sis_t"], 1),
              ("Mão de obra", data["mo"].capitalize(), 1), ("Quantidade de animais", f"{qty} (em lactação e secas)", 2),
              ("Preço unitário previsto", price_prev, 1), ("Preço unitário obtido", price_obt, 2),
              ("Produtividade prevista", prod_prev, 1), ("Produtividade obtida", prod_obt, 2), ("Área utilizada / pastagem", f"{nf(area, 1)} ha", 3)])
    else:
        conf = form.place == "conf"
        d.kv([("Fase de exploração", form.title, 1), ("Produto principal", form.product, 1), ("Relação com a cadeia", data["chain"], 1),
              ("Tecnologia", data["tech"], 1), ("Sistema de exploração", "Confinamento" if conf else data["sis_t"], 1), ("Mão de obra", data["mo"].capitalize(), 1),
              ("Início do confinamento", dd.get("conf") or DASH, 1) if conf else ("Início do confinamento", "Não se aplica", 1),
              ("Quantidade de animais", f"{qty} · {nf(heads)} cabeças no ano", 2),
              ("Preço unitário previsto", price_prev, 1), ("Preço unitário obtido", price_obt, 2),
              ("Produtividade prevista", prod_prev, 1), ("Produtividade obtida", prod_obt, 2),
              ("Área utilizada / pastagem", f"{nf(area, 1)} ha" + (" (confinamento)" if conf else ""), 3)])
    d.note(data["prod_note"] + " Preço e produtividade da planilha da empresa.")
    d.heading(4, "Imóveis utilizados na produção")
    d.table([("Imóvel", 2.2, "left"), ("Matrícula", 1, "left"), ("CAR", 2.6, "left"), ("Área (ha)", 0.9, "right"), ("Município/UF", 1.5, "left"),
             ("Origem", 1, "left"), ("CPF do cedente", 1.5, "left")],
            [[p["t"], _v(p["mat"]), _v(p["car"]), nf(p["ha"], 1), _v(p["mun_uf"]), p["origem"], _v(p["cpf"]) if p["origem_k"] != "proprio" else DASH] for p in data["props"]],
            ["Total", "", "", nf(area, 1), "", "", ""], size=9.5)

    # 5 a 8
    d.heading(5, "Prestador da informação e responsável técnico")
    d.kv([("CPF/CNPJ do prestador", _v(co["document"]), 1), ("Nome / razão social", _v(co["legal"]), 2),
          ("Endereço", _v(co["address"]), 2), ("Complemento / referência", _v(co["complement"]), 1),
          ("Responsável técnico", _v(rt["name"]), 2), ("CPF do responsável", _v(rt["cpf"]), 1),
          ("Conselho de classe", _v(rt["council"]), 1), ("Número do registro", _v(rt["number"]), 2)])
    d.heading(6, "Arrendamentos e custos")
    cedido = any(p["origem_k"] != "proprio" for p in data["props"])
    terra = "R$ " + nf(dd["arr_terra"], 2) + (" · cessão gratuita, conforme contrato" if cedido and not dd["arr_terra"] else "")
    d.kv([("Arrendamento de terra / instalações", terra, 2), ("Arrendamento de água", "R$ " + nf(dd["arr_agua"], 2), 1),
          ("Tratores e implementos de terceiros", nf(dd["maq"]) + "%", 1), ("Unidade de custo", f"por {unit_cost}", 2),
          ("Custeio por unidade", "R$ " + nf(data["custeio"], 2), 1), ("Custo direto por unidade", "R$ " + nf(data["direto"], 2), 2)])
    d.note(f"Custeio = insumos e serviços. Custo direto = custeio + assistência técnica, mão de obra, impostos e demais custos operacionais + arrendamentos. Planilha da empresa com preços de {calc['ref']}.")
    d.heading(7, "Validação final")
    d.kv([("Local", _v(dd.get("local")), 2), ("Data", _v(dd.get("data")), 1)])
    _signatures(d, (c["name"], f"Cliente · {c['document']}" if c["document"] else "Cliente"),
                (rt["name"] or "Responsável técnico", " · ".join(x for x in (rt.get("role", ""), rt.get("label", "")) if x)))
    d.heading(8, "Observações")
    obs = (dd.get("obs") or "").strip() or "Sem observações."
    lines = _lines(obs, 10.5, 400, WIDTH - 28)
    h = max(44, 20 + 15 * len(lines))
    d.need(h + 10)
    d.box(LEFT, d.y, WIDTH, h)
    for i, line in enumerate(lines):
        d.p.text(LEFT + 14, d.y + 22 + i * 15, line, 10.5, 400, INK)
    d.y += h + 12

    # 9 em diante · estudos técnicos da empresa
    sec = dd.get("secoes") or {}
    k = 9
    _new_page(d)
    gross, cost, net = calc["gross"], calc["cost"], calc["net"]
    margin = (net / gross * 100) if gross else 0.0
    fits = sim.get("cabe") or sim.get("fora_do_pasto")
    if sec.get("resumo", True):
        d.heading(k, "Resumo técnico")
        k += 1
        d.need(92)
        ok = net > 0
        title = ("A produção é viável" if ok else "A produção não fecha a conta") + (" e cabe nos pastos dos imóveis." if fits else ", mas falta pasto nos imóveis.")
        on = [i for i in sim.get("imoveis") or [] if i.get("on")]
        tab = bool(on) and all(i.get("tabela") for i in on if not i.get("sem_analise"))
        if tab:
            past_on = sum(i["pasto"] for i in on)
            use = (sum(i["outras_ha"] + i["ha"] for i in on) / past_on * 100) if past_on else 0.0
        else:
            cap_on = sum(i["cap"] for i in on)
            use = (sum(i["outras_ua"] + i["ua"] for i in on) / cap_on * 100) if cap_on else 0.0
        sub = f"Receita líquida {'obtida' if data['closed'] else 'prevista'} de {brl(net)} em {data['year']}, com margem de {nf(margin)}%."
        if not sim.get("fora_do_pasto") and use:
            sub += f" Com as produções do ano, os pastos dos imóveis ficam com {nf(use)}% da capacidade."
        d.p.rect(LEFT, d.y, WIDTH, 80, DARK, radius=12)
        d.p.text(LEFT + 20, d.y + 22, "CONCLUSÃO", 9.5, 600, "#C9DDBF", spacing=0.6)
        d.p.text(LEFT + 20, d.y + 46, title, 15, 800, "#FFFFFF")
        for i, line in enumerate(_lines(sub, 10, 400, WIDTH - 40)[:2]):
            d.p.text(LEFT + 20, d.y + 64 + i * 13, line, 10, 400, "#DDE8D6")
        d.y += 94
        _kpis(d, [("Receita bruta", brl(gross), f"{brl(gross / n if n else 0)} por {unit_cost}", INK),
                  ("Custo operacional", brl(cost), f"{brl(cost / n if n else 0)} por {unit_cost}", INK),
                  ("Receita líquida", brl(net), f"margem de {nf(margin)}%", "#1B6B33" if net >= 0 else "#A11D14"),
                  ("Líquida por unidade", brl(net / n if n else 0), f"por {unit_cost} no ano", INK)])
        if calc["missing"]:
            d.note("Sem preço na planilha: " + ", ".join(calc["missing"]) + ". Esses itens ficaram fora da conta.")
    if sec.get("mapa", True) or sec.get("capacidade", True):
        d.heading(k, "Imóveis e capacidade de apascentamento" if sec.get("capacidade", True) else "Mapa dos imóveis")
        k += 1
        if sec.get("mapa", True):
            d.note("Perímetros e pastos da análise de uso do solo (imagens de satélite)." if _maps(d, data["props"])
                   else "Os imóveis ainda não têm perímetro desenhado no SiSGeo.")
        if sec.get("capacidade", True):
            if sim.get("fora_do_pasto"):
                d.note("Confinamento: o gado come no cocho e não usa a capacidade dos pastos.")
            else:
                ims = [i for i in sim.get("imoveis") or [] if i.get("on")]
                rows, tot = [], [0.0, 0.0, 0.0, 0.0]
                tab_ha = bool(ims) and all(i.get("tabela") for i in ims if not i.get("sem_analise"))
            if not sim.get("fora_do_pasto") and tab_ha:
                # imóveis pela tabela da empresa: tudo em hectares (pasto, outras produções, esta produção)
                for i in ims:
                    u = (i["outras_ha"] + i["ha"]) / i["pasto"] * 100 if i["pasto"] else 0
                    rows.append([i["t"], nf(i["pasto"], 1), nf(i["outras_ha"], 1) if i["outras_ha"] > 0.05 else DASH, nf(i["ha"], 1), nf(max(0.0, i["pasto"] - i["outras_ha"] - i["ha"]), 1), f"{nf(u)}%"])
                    tot = [tot[0] + i["pasto"], tot[1] + i["outras_ha"], tot[2] + i["ha"], 0.0]
                free = max(0.0, tot[0] - tot[1] - tot[2])
                d.table([("Imóvel", 2.4, "left"), ("Pasto (ha)", 1.1, "right"), ("Outras produções (ha)", 1.5, "right"), ("Esta produção (ha)", 1.4, "right"),
                         ("Sobra (ha)", 1.0, "right"), ("Uso", 0.7, "right")], rows,
                        ["Total", nf(tot[0], 1), nf(tot[1], 1) if tot[1] > 0.05 else DASH, nf(tot[2], 1), nf(free, 1),
                         f"{nf((tot[1] + tot[2]) / tot[0] * 100) if tot[0] else 0}%"], size=10)
                tb = sim.get("tabela") or {}
                d.note(f"Área por cabeça do laudo de capacidade de apascentamento da empresa: {nf(tb.get('ha', 0), 2)} ha por cabeça, "
                       f"sistema {str((sim.get('sistema') or {}).get('t', '')).lower()}.")
            elif not sim.get("fora_do_pasto"):
                for i in ims:
                    u = (i["outras_ua"] + i["ua"]) / i["cap"] * 100 if i["cap"] else 0
                    rows.append([i["t"], nf(i["ha"], 1), f"{nf(i['cap'])} UA", f"{nf(i['outras_ua'])} UA" if i["outras_ua"] else DASH, f"{nf(i['ua'])} UA", f"{nf(u)}%"])
                    tot = [tot[0] + i["ha"], tot[1] + i["cap"], tot[2] + i["outras_ua"], tot[3] + i["ua"]]
                d.table([("Imóvel", 2.4, "left"), ("Área usada (ha)", 1.2, "right"), ("Pasto sustenta", 1.2, "right"), ("Outras produções", 1.3, "right"),
                         ("Esta produção", 1.1, "right"), ("Uso", 0.7, "right")], rows,
                        ["Total", nf(tot[0], 1), f"{nf(tot[1])} UA", f"{nf(tot[2])} UA" if tot[2] else DASH, f"{nf(tot[3])} UA",
                         f"{nf((tot[2] + tot[3]) / tot[1] * 100) if tot[1] else 0}%"], size=10)
                d.note("UA = 450 kg de peso vivo. Capacidade de suporte no ano pelo método da Embrapa, com o capim e o estado de cada pasto "
                       "avaliados pelo responsável técnico (laudo de capacidade de apascentamento da empresa).")
    if sec.get("rebanho", True) and sim.get("rebanho"):
        d.heading(k, f"Rebanho da produção em {data['year']}")
        k += 1
        reb = sim["rebanho"]
        conf = sim.get("fora_do_pasto")
        on_r = [i for i in sim.get("imoveis") or [] if i.get("on") and not i.get("sem_analise")]
        if conf or (on_r and all(i.get("tabela") for i in on_r)):
            # confinamento ou área pela tabela da empresa: a UA não entra na conta, só as cabeças
            d.table([("Categoria", 4.4, "left"), ("Cabeças", 1, "right")], [[x["t"], nf(x["q"])] for x in reb["cats"]], ["Total", nf(reb["cabecas"])], size=10)
        else:
            d.table([("Categoria", 3.4, "left"), ("Cabeças", 1, "right"), ("UA", 1, "right")],
                    [[x["t"], nf(x["q"]), nf(x["ua"], 1)] for x in reb["cats"]],
                    ["Total", nf(reb["cabecas"]), nf(reb["ua"], 1)], size=10)
        idx = "; ".join(f"{a} {b}" for a, b in (sim.get("modelo") or {}).get("indices", []))
        d.note(f"Planilha {data['model']['t'].lower()}, mão de obra {data['mo']}." + (f" Índices: {idx}." if idx else ""))
    if sec.get("receita", True):
        d.heading(k, "Receita e custos")
        k += 1
        d.table([("Vendas", 3, "left"), ("Quantidade", 1.3, "right"), ("Preço", 1.3, "right"), ("Total", 1.3, "right")],
                [[r["t"], f"{nf(r['qty'], 0)} {r['unit']}", ("R$ " + nf(r["price"], 2)) if r["price"] is not None else "sem preço", brl(r["total"])] for r in calc["revenue"]],
                ["Receita bruta", "", "", brl(gross)], size=10)
        d.table([("Custos", 3.6, "left"), ("Total", 1.3, "right"), ("Parte", 0.8, "right")],
                [[g["t"], brl(g["total"]), f"{nf(g['total'] / cost * 100) if cost else 0}%"] for g in calc["costs"]],
                ["Custo operacional", brl(cost), "100%"], size=10)
    if sec.get("cadastro", True) and sim.get("cadastro"):
        d.heading(k, "Conferência com o cadastro de semoventes")
        k += 1
        d.table([("Grupo", 3, "left"), ("A produção pede", 1.3, "right"), ("No cadastro", 1.2, "right"), ("Situação", 1.8, "left")],
                [[x["t"], nf(x["pede"]), nf(x["tem"]), "Confere" if x["ok"] else f"Faltam {nf(x['pede'] - x['tem'])}" + ("" if x["obrigatorio"] else " (recomendado)")]
                 for x in sim["cadastro"]], size=10)
    d.heading(k, "Método")
    d.para("A receita e o custo vêm da evolução do rebanho da planilha escolhida (forma de exploração, tecnologia e mão de obra), com os preços "
           f"de referência de {calc['ref']} da região. A capacidade dos pastos vem da análise de uso do solo e do laudo de capacidade de "
           "apascentamento da empresa.", 10.5)
    pdf = d.finish()
    return pdf, d.page
