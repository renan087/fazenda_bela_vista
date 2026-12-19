"""PDF do laudo de avaliação do imóvel rural (modelo próprio do SiSGeo, folha A4 em pé).

Usa o cabeçalho com o logotipo da empresa de assistência técnica e o rodapé do contrato de cessão. No fim entram o anexo
de imagens (o mapa do uso do solo, quando as áreas vieram da análise do SiSGeo, e as fotos das benfeitorias) e a lista
dos documentos anexados; os PDFs desses documentos vêm logo depois, na ordem da lista.
"""
from __future__ import annotations

import io
import re
from datetime import date
from typing import Any

from app.services.area_cession_pdf import BOTTOM, DARK, INK, LEFT, LINE, RIGHT, SUB, WIDTH, _Doc, _draw_kv, _kv_grid, _lines, long_date
from app.services.area_report import _register_fonts
from app.services.extenso import reais as reais_por_extenso
from app.services.area_valuation import ESTADOS, FATOR, USOS, brl, num

SOFT = "#F6F8F5"


def fmt_car(car: str) -> str:
    """Número do CAR com a pontuação do recibo: UF-0000000-XXXX.XXXX.XXXX.XXXX.XXXX.XXXX.XXXX.XXXX."""
    m = re.match(r"^\s*([A-Z]{2})-?(\d{7})-?([0-9A-F.]{32,40})\s*$", (car or "").upper())
    if not m:
        return car or ""
    code = re.sub(r"[^0-9A-F]", "", m.group(3))
    return f"{m.group(1)}-{m.group(2)}-" + ".".join(code[i:i + 4] for i in range(0, len(code), 4)) if len(code) == 32 else car


class _Laudo(_Doc):
    """Tópico (heading) só é desenhado junto com o que vem depois: se os dois não cabem no fim da folha, o tópico vai
    para a próxima. Entre um tópico e outro fica um respiro maior."""

    ANTES_DO_TOPICO = 12

    def heading(self, n: int, text: str) -> None:
        self._topico = (n, text)

    def need(self, height: float) -> None:
        topico, self._topico = getattr(self, "_topico", None), None
        if topico is None:
            return super().need(height)
        pagina = self.page
        super().need(self.ANTES_DO_TOPICO + 28 + height)
        if self.page == pagina:
            self.y += self.ANTES_DO_TOPICO
        super().heading(*topico)

    def finish(self) -> bytes:
        if getattr(self, "_topico", None):
            self.need(0)
        return super().finish()

    def para(self, text: str, size: float = 11, color: str = INK, weight: int = 400, gap: float = 6) -> None:
        lines = _lines(text, size, weight, WIDTH)
        for line in lines:
            self.need(size * 1.55)
            self.p.text(LEFT, self.y + size, line, size, weight, color)
            self.y += size * 1.55
        self.y += gap

    def kv(self, cells: list[tuple[str, str, int]], cols: list[float] | None = None) -> None:
        cells = [c for c in cells if c[1]]
        if not cells:
            self.note("Não informado pelo responsável técnico.")
            return
        grid = _kv_grid(cells, cols or [1, 1, 1], WIDTH - 28)
        h = grid[-1][1] + 28
        self.need(h)
        self.box(LEFT, self.y, WIDTH, h)
        _draw_kv(self, LEFT + 14, self.y + 14, grid)
        self.y += h + 12

    def table(self, cols: list[tuple[str, float, str]], rows: list[list[str]], foot: list[str] | None = None, size: float = 10.5) -> None:
        widths = [w for _, w, _ in cols]
        unit = WIDTH / sum(widths)
        xs, x = [], LEFT
        for w in widths:
            xs.append(x)
            x += w * unit
        row_h = size * 2.3

        def cell(i: int, y: float, text: str, weight: int, color: str) -> None:
            _, w, align = cols[i]
            w *= unit
            from app.services.area_report import _fit_text

            text = _fit_text(text, size, weight, w - 14)
            if align == "right":
                self.p.text(xs[i] + w - 7, y, text, size, weight, color, align="right")
            else:
                self.p.text(xs[i] + 7, y, text, size, weight, color)

        def head() -> None:
            self.p.rect(LEFT, self.y, WIDTH, row_h, SOFT)
            for i, (t, _, _) in enumerate(cols):
                cell(i, self.y + row_h / 2 + size * 0.35, t, 600, SUB)
            self.y += row_h

        self.need(row_h * 2)
        head()
        for r in rows:
            if self.y + row_h > BOTTOM:
                self.need(BOTTOM)
                head()
            for i, t in enumerate(r):
                cell(i, self.y + row_h / 2 + size * 0.35, t, 400, INK)
            self.y += row_h
            self.p.line(LEFT, self.y, RIGHT, self.y, LINE)
        if foot:
            self.need(row_h)
            for i, t in enumerate(foot):
                cell(i, self.y + row_h / 2 + size * 0.35, t, 700, INK)
            self.y += row_h
        self.y += 12

    def note(self, text: str) -> None:
        self.para(text, 9.5, SUB, gap=8)


def _swatch_table(d: _Laudo, calc: dict) -> None:
    rows = [[c["name"], num(c["area"], 4), c["subclasse"], num(c["fator_classe"]), c["acesso"], num(c["fator"]), f"R$ {brl(c['valor_ha'])}", f"R$ {brl(c['valor'])}"]
            for c in calc["classes"]]
    d.table([("Uso do solo", 2.3, "left"), ("Área (ha)", 1.1, "right"), ("Classe", 0.8, "left"), ("Fator", 0.75, "right"), ("Acesso", 1.1, "left"),
             ("Fator final", 0.95, "right"), ("Valor por ha", 1.3, "right"), ("Valor", 1.5, "right")], rows,
            ["Terra nua", num(calc["area"], 4), "", "", "", num(calc["nota"]), "", f"R$ {brl(calc['terra'])}"], size=9.5)


def _map(data: dict) -> Any:
    from app.services.area_report import render_map
    from app.services.area_valuation import map_overlays

    uso = data.get("uso_mapa") or {}
    if not data.get("geometry") or not uso.get("overlays"):
        return None
    try:
        overlays = map_overlays(uso["overlays"], data.get("uso_grupos") or {})  # mesmas cores da legenda
        img, _, _ = render_map(data["geometry"], 1400, 900, overlays=overlays, overlay_bounds=uso.get("overlay_bounds"), fetcher=data.get("fetcher"))
        return img
    except Exception:
        return None


def build(data: dict) -> bytes:
    _register_fonts()
    pdf, pages = _draw(data, 1)
    if pages != 1:
        pdf, _ = _draw(data, pages)
    return _append(pdf, data.get("attachments") or [])


def _append(pdf: bytes, attachments: list[tuple[str, bytes]]) -> bytes:
    if not attachments:
        return pdf
    import pypdfium2 as pdfium

    doc = pdfium.PdfDocument(pdf)
    try:
        for _, extra in attachments:
            try:
                other = pdfium.PdfDocument(extra)
            except Exception:
                continue
            doc.import_pages(other)
            other.close()
        out = io.BytesIO()
        doc.save(out)
        return out.getvalue()
    finally:
        doc.close()


def _draw(data: dict, total: int) -> tuple[bytes, int]:
    calc, prop, dados = data["calc"], data["property"], data.get("dados") or {}
    head = {"logo": data.get("logo"), "name": data["company"].get("name", ""), "document": data["company"].get("document", ""), "city": data["company"].get("city", ""),
            "number": data.get("number", ""), "contact": data.get("contact", "")}
    d = _Laudo(total, f"Laudo de avaliação nº {data['number']} · {prop['name']}", 0, head)
    d.title("Laudo de avaliação do imóvel rural")
    d.p.text(LEFT, d.y + 2, f"Nº {data['number']} · emitido em {data['issued'].strftime('%d/%m/%Y')} · conforme a NBR 14653-3 (avaliação de imóveis rurais)", 10.5, 400, SUB)
    d.y += 18
    # resumo
    d.need(96)
    d.p.rect(LEFT, d.y, WIDTH, 84, DARK, radius=12)
    d.p.text(LEFT + 20, d.y + 26, "VALOR DE MERCADO DO IMÓVEL", 9.5, 600, "#C9DDBF", spacing=0.6)
    d.p.text(LEFT + 20, d.y + 60, f"R$ {brl(calc['valor'])}", 26, 800, "#FFFFFF")
    third = [("Terra nua", f"R$ {brl(calc['terra'])}"), ("Benfeitorias", f"R$ {brl(calc['benf'])}"), ("Por hectare", f"R$ {brl(calc['por_ha'])}")]
    for i, (k, v) in enumerate(third):
        x = LEFT + 330 + i * 128
        d.p.text(x, d.y + 32, k.upper(), 9, 600, "#C9DDBF", spacing=0.5)
        d.p.text(x, d.y + 54, v, 12, 700, "#FFFFFF")
    d.y += 100

    d.need(60)
    d.heading(1, "Solicitante e finalidade")
    em = data.get("emissao") or {}
    linha = [("Solicitante", em.get("solicitante") or dados.get("solicitante") or prop.get("client") or "", 2),
             ("Finalidade", data.get("purpose") or dados.get("finalidade") or "", 1),
             ("Vistoria", dados.get("data_vistoria", ""), 1), ("Acompanhou a vistoria", dados.get("acompanhante", ""), 2)]
    if em.get("banco"):
        linha.insert(2, ("Banco", em["banco"], 2))
    d.kv(linha)
    onus = [o for o in dados.get("onus") or [] if o.get("situacao") != "baixada"]
    livre = "o parecer considera o imóvel livre de ônus, conforme a certidão de inteiro teor" if not onus else \
        "o valor não desconta os ônus registrados na matrícula (item 10), que seguem com o imóvel até a baixa no cartório"
    d.note(f"Pressupostos e ressalvas: {livre}. A área não foi medida em campo: "
           "o uso atual veio das imagens de satélite e dos documentos anexos, conferidos pelo responsável técnico.")

    d.need(80)
    d.heading(2, "Identificação do imóvel")
    cells = [("Imóvel", prop["name"], 2), ("Município", prop.get("location", ""), 1), ("Área total", prop.get("area_label", ""), 1),
             ("Proprietário(s)", prop.get("owners", ""), 2), ("CCIR", prop.get("ccir", ""), 1), ("ITR / CIB", prop.get("itr", ""), 1),
             ("Matrícula(s)", prop.get("registration", ""), 1), ("Cartório", prop.get("office", ""), 3)]
    if dados.get("livro_folha") or dados.get("aberta_em"):
        cells += [("Livro e folha", dados.get("livro_folha", ""), 2), ("Matrícula aberta em", dados.get("aberta_em", ""), 1)]
    if prop.get("car"):
        cells.append(("Número do CAR", fmt_car(prop["car"]), 3))
    d.kv(cells)
    if prop.get("parcels"):
        d.table([("Matrícula", 1, "left"), ("Livro", 0.7, "left"), ("Folha", 0.7, "left"), ("Data", 0.9, "left"), ("Cartório", 3, "left")],
                [[p.get("registration", ""), p.get("book", ""), p.get("sheet", ""), p.get("date", ""), p.get("office", "")] for p in prop["parcels"]], size=9.5)
    if dados.get("confrontacoes"):
        d.para(f"Confrontações: {dados['confrontacoes']}", 10.5)

    d.need(60)
    d.heading(3, "Localização e ambiente")
    sim = lambda k, ref: (f"Sim{' · ' + dados[ref] if dados.get(ref) else ''}" if dados.get(k) else "Nada consta") if k in dados else ""  # noqa: E731
    d.kv([("Roteiro de acesso", dados.get("roteiro") or prop.get("access", ""), 3), ("Coordenada", dados.get("coordenada", ""), 1), ("Situação e acesso", dados.get("acesso", ""), 2),
          ("Bioma", dados.get("bioma", ""), 1), ("Bacia hidrográfica", dados.get("bacia", ""), 1), ("Reserva legal exigida", dados.get("reserva_exigida", ""), 1),
          ("Solo", dados.get("solo", ""), 3),
          ("Reserva legal (CAR)", prop.get("rl", ""), 1), ("APP (CAR)", prop.get("app", ""), 1), ("Reserva legal averbada", sim("rl_averbada", "rl_ref"), 1),
          ("Georreferenciamento averbado", sim("geo_averbado", "geo_ref"), 1), ("Restrições", dados.get("restricoes", ""), 2)])

    d.need(120)
    d.heading(4, "Uso do solo e capacidade de uso")
    if data.get("uso_fonte"):
        d.note(f"Áreas da análise de imagens de satélite do SiSGeo de {data.get('uso_data', '')} ({data['uso_fonte']}), conferidas pelo responsável técnico.")
    d.note("Classes de capacidade de uso da terra (I a VIII), com a subclasse da limitação principal (s solo, e erosão, a excesso de água, c clima). "
           "O fator de acesso considera a situação e as condições de acesso ao imóvel.")
    _swatch_table(d, calc)

    d.need(80)
    d.heading(5, "Metodologia")
    d.para("Terra nua: método comparativo direto de dados de mercado. O valor do hectare ideal na região vem da pesquisa de imóveis parecidos (item 8) e é "
           "ajustado, em cada uso do solo, pelo fator da classe de capacidade de uso e pelo fator de situação e acesso.", 10.5)
    d.para("Benfeitorias: método da quantificação do custo. Cada benfeitoria vale o custo de uma nova igual, na região, multiplicado pelo fator de "
           "conservação e uso (depreciação física pelo estado e funcional pelo uso, tabela do item 7.1).", 10.5)
    d.note(f"Nota agronômica do imóvel {num(calc['nota'])} (média dos fatores pela área) · hectare ideal R$ {brl(calc['ideal_ha'])}.")

    d.need(60)
    d.heading(6, "Cálculo da terra nua")
    d.para(f"Valor da terra nua = área × R$ {brl(calc['ideal_ha'])} × fator da classe × fator de acesso = R$ {brl(calc['terra'])}.", 10.5)

    d.need(100)
    d.heading(7, "Benfeitorias")
    rows = [[b["nome"], b["material"] or b["tipo_nome"], f"{num(b['qtd'], 2 if b['qtd'] % 1 else 0)} {b['unidade']}", str(b["ano"] or "—"), ESTADOS[b["estado"]],
             num(b["fator"]), f"R$ {brl(b['novo'])}", f"R$ {brl(b['hoje'])}"] for b in calc["benfeitorias"]]
    if rows:
        d.table([("Benfeitoria", 1.6, "left"), ("Material ou padrão", 2.2, "left"), ("Medida", 1, "right"), ("Ano", 0.6, "right"), ("Estado", 0.85, "left"),
                 ("Fator", 0.6, "right"), ("Se fosse nova", 1.25, "right"), ("Vale hoje", 1.25, "right")], rows,
                ["Total", "", "", "", "", "", "", f"R$ {brl(calc['benf'])}"], size=9)
    else:
        d.para("Nenhuma benfeitoria informada.", 10.5, SUB)
    d.need(150)
    d.p.text(LEFT, d.y + 12, "7.1 Fator de conservação e uso", 11, 700, DARK)
    d.y += 20
    d.table([("Estado", 1.2, "left")] + [(f"Uso {n.lower()} ({int(f * 100)}%)", 1, "right") for n, f in USOS],
            [[e] + [num(FATOR[i][j]) for j in range(4)] for i, e in enumerate(ESTADOS)], size=9)
    d.note("Fonte: tabela de depreciação física e funcional (IBAPE-SP, adaptada de Mangossi).")

    pesquisa = (data.get("partes") or {}).get("pesquisa", True)  # parte do modelo (aba Laudos)
    n = 8 if pesquisa else 7
    am = calc["amostras"]
    if pesquisa:
        d.need(90)
        d.heading(8, "Pesquisa de mercado")
    if pesquisa and am:
        d.table([("Imóvel parecido na região", 2.6, "left"), ("Negócio", 0.9, "left"), ("Data", 0.9, "left"), ("Área (ha)", 1, "right"), ("Preço", 1.4, "right"),
                 ("Por ha", 1.2, "right")],
                [[f"{a['nome']}{' · ' + a['lugar'] if a['lugar'] else ''}", "Venda" if a["tipo"] == "venda" else "Oferta", a["data"], num(a["area"], 4),
                  f"R$ {brl(a['preco'])}", f"R$ {brl(a['por_ha'])}"] for a in am], ["Média", "", "", "", "", f"R$ {brl(calc['media_ha'])}"], size=9.5)
        d.note(f"Os {len(am)} negócios ficam a até {num(calc['desvio_pct'], 1)}% da média. Ofertas e vendas na região, informadas pelo responsável técnico.")
    elif pesquisa:
        d.para("O responsável técnico informou o valor do hectare ideal sem amostras na pesquisa.", 10.5, SUB)

    d.need(110)
    d.heading(n + 1, "Valor por componente")
    d.table([("Componente", 3, "left"), ("Parte do valor", 1, "right"), ("Valor", 1.5, "right")],
            [["Terra nua", f"{calc['pct_terra']}%", f"R$ {brl(calc['terra'])}"], ["Benfeitorias", f"{calc['pct_benf']}%", f"R$ {brl(calc['benf'])}"]],
            ["Total calculado", "100%", f"R$ {brl(calc['total'])}"])

    d.need(70)
    d.heading(n + 2, "Domínio, garantias e pendências")
    d.kv([("Domínio", dados.get("dominio", ""), 1), ("Liquidez", dados.get("liquidez", ""), 1), ("Garantias e pendências", dados.get("riscos", ""), 3)])
    if dados.get("onus"):
        sit = {"vigor": "Em vigor", "vencida": "Vencida, sem baixa", "baixada": "Baixada"}
        ativos = [o for o in dados["onus"] if o.get("situacao") != "baixada"]
        if ativos:
            d.table([("Registro", 0.8, "left"), ("Ônus", 2.2, "left"), ("Credor", 1.8, "left"), ("Valor", 1.3, "right"), ("Vencimento", 1.1, "left"), ("Situação", 1.4, "left")],
                    [[o.get("ref", ""), o.get("tipo", ""), o.get("credor", ""), o.get("valor", ""), o.get("vencimento", ""), sit.get(o.get("situacao"), "")] for o in ativos], size=9.5)
        if dados.get("certidao"):
            d.note(f"Ônus lidos da {dados['certidao']}, conferidos pelo responsável técnico.")
    d.note("Recomenda-se que operações futuras com o imóvel sejam precedidas do georreferenciamento certificado pelo Incra e averbado na matrícula "
           "(Lei 6.015/1973, art. 176, e Decreto 4.449/2002).")

    d.need(220)
    d.heading(n + 3, "Conclusão")
    d.para(f"Pelo exposto, o valor de mercado de {prop['name']}, com {prop.get('area_label', '')}, terra nua e benfeitorias, é de R$ {brl(calc['valor'])} "
           f"({reais_por_extenso(calc['valor'])}), em {long_date(data['issued'])}.", 11.5, INK, 500)
    if data.get("texto_final"):
        d.para(data["texto_final"], 10.5)
    if dados.get("observacoes"):
        d.para(dados["observacoes"], 10.5)
    tech = data.get("technician") or {}
    d.need(110)
    d.y += 50
    d.p.line(LEFT + 180, d.y, RIGHT - 180, d.y, "#9AA59E")
    d.p.text((LEFT + RIGHT) / 2, d.y + 16, tech.get("name") or "Responsável técnico", 11.5, 600, INK, align="center")
    art = (data.get("emissao") or {}).get("art", "")
    sub = " · ".join(x for x in [tech.get("title", ""), tech.get("council", ""), f"ART nº {art}" if art else ""] if x)
    if sub:
        d.p.text((LEFT + RIGHT) / 2, d.y + 32, sub, 10, 400, SUB, align="center")
    d.y += 48

    # anexos
    img = _map(data)
    photos = data.get("photos") or []
    docs = data.get("doc_list") or []
    if img is not None or photos or docs:
        d.foot()
        d.c.showPage()
        d.page += 1
        d._top()
    if img is not None:
        d.p.text(LEFT, d.y + 16, "A · ANEXO · IMAGENS DO IMÓVEL", 12.5, 700, DARK, spacing=0.75)
        d.y += 28
        h = WIDTH * img.height / img.width
        d.p.image(img, LEFT, d.y, WIDTH, h)
        d.y += h + 10
        col_w = WIDTH / 2
        for i, c in enumerate(calc["classes"]):
            x = LEFT + (i % 2) * col_w
            yy = d.y + (i // 2) * 18
            d.p.rect(x, yy, 10, 10, c["color"], radius=3)
            d.p.text(x + 16, yy + 9, f"{c['name']} · {num(c['area'], 2)} ha · {num(100 * c['area'] / calc['area'], 1) if calc['area'] else '0'}%", 10, 400, INK)
        d.y += ((len(calc["classes"]) + 1) // 2) * 18 + 14
    if photos:
        from PIL import Image

        d.need(40)
        d.p.text(LEFT, d.y + 16, "FOTOS DAS BENFEITORIAS", 11, 700, DARK, spacing=0.6)
        d.y += 26
        w = (WIDTH - 24) / 3
        for i, (name, raw) in enumerate(photos[:24]):
            if i % 3 == 0:
                d.need(w * 0.75 + 30)
            try:
                im = Image.open(io.BytesIO(raw))
            except Exception:
                continue
            x = LEFT + (i % 3) * (w + 12)
            d.p.image(im.resize((int(w * 2), int(w * 1.5))), x, d.y, w, w * 0.75)
            d.p.text(x, d.y + w * 0.75 + 14, name[:44], 9.5, 400, SUB)
            if i % 3 == 2 or i == len(photos) - 1:
                d.y += w * 0.75 + 26
    if docs:
        d.need(60)
        d.p.text(LEFT, d.y + 16, f"{'B' if img is not None else 'A'} · DOCUMENTOS ANEXADOS", 12.5, 700, DARK, spacing=0.75)
        d.y += 28
        d.table([("Documento", 3, "left"), ("Páginas", 0.8, "right")], [[n, str(p) if p else "—"] for n, p in docs],
                ["Total", str(sum(p for _, p in docs))])
        d.note("Os documentos seguem logo depois desta página, na ordem da lista.")
    return d.finish(), d.page


