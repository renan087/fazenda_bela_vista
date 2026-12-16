"""Glebas do SiSGeo: dentro do imóvel com margem, cerca em faixa, KML para o banco e só da própria conta."""

import io
import json
import shutil
import subprocess
import zipfile
from pathlib import Path
from xml.etree import ElementTree

import pytest
from fastapi.staticfiles import StaticFiles

from app.models.area_record import AreaGleba
from app.services import area_glebas as g
from app.services.area_records import AreaRecordError
from tests.test_sisgeo_saved import BIA, SQUARE, geo  # noqa: F401

NS = {"k": "http://www.opengis.net/kml/2.2"}
ROOT = Path(__file__).resolve().parents[1]


def box(x0, y0, x1, y1):
    """Retângulo em metros a partir do canto do imóvel (-47, -19), que mede cerca de 1.053 x 1.107 m."""
    p = g.Plane(-47.0, -19.0)
    return [[-47 + x / p.kx, -19 + y / p.ky] for x, y in ((x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0))]


def dados(**extra):
    return {"kind": "area", "name": "Café do alto", "description": "Café arábica", "margin_m": 5, "ring": box(50, 50, 450, 450), **extra}


@pytest.fixture
def conta(geo):  # noqa: F811
    csrf = geo.csrf
    imovel = geo.client.post("/sisgeo/imoveis/salvar", data={"csrf_token": csrf, "name": "Fazenda Boa Vista", "geometry": json.dumps(SQUARE)}).json()["data"]["properties"][0]["id"]

    geo.client.app.mount("/static", StaticFiles(directory="app/static"), name="static")

    class Conta:
        id = imovel
        client, sessions = geo.client, geo.sessions

        def login(self, email):
            geo.login(email)
            self.csrf = geo.csrf

        def post(self, url, **data):
            return self.client.post(url, data={"csrf_token": self.csrf, **data})

        def salva(self, **extra):
            return self.post(f"/sisgeo/imoveis/{imovel}/glebas/salvar", dados=json.dumps(dados(**extra)))

    c = Conta()
    c.csrf = csrf
    return c


def test_salva_gleba_e_mostra_na_pagina(conta):
    out = conta.salva(beneficiary_document="529.982.247-25", incra_code="304.026.020.834-1").json()
    assert out["ok"], out
    gleba = out["data"]["glebas"][0]
    assert gleba["area_ha"] == pytest.approx(16, abs=0.05) and gleba["fits"] and gleba["incra_code"] == "3040260208341"
    page = conta.client.get(f"/sisgeo/imoveis/{conta.id}/glebas")
    assert page.status_code == 200 and "Fazenda Boa Vista" in page.text and "sisgeo_glebas.js" in page.text


@pytest.mark.parametrize(("extra", "parte"), [
    ({"ring": box(2, 50, 450, 450)}, "margem de 5 m"),
    ({"ring": box(-200, 50, 450, 450)}, "margem de 5 m"),
    ({"ring": [box(50, 50, 450, 450)[i] for i in (0, 2, 1, 3, 0)]}, "cruza ele mesmo"),
    ({"ring": box(50, 50, 450, 450)[:2]}, "3 cantos"),
    ({"name": " "}, "nome"),
    ({"description": ""}, "descrição"),
    ({"beneficiary_document": "123"}, "CPF"),
    ({"incra_code": "99"}, "INCRA"),
    ({"uncultivated": [box(20, 20, 480, 480)]}, "gleba inteira"),
])
def test_recusa_o_que_o_banco_devolveria(conta, extra, parte):
    res = conta.salva(**extra)
    assert res.status_code == 422 and parte in res.json()["message"]


def test_mais_de_100_pontos_e_recusado(conta):
    linha = box(50, 50, 450, 450)
    borda = [[linha[0][0] + (linha[1][0] - linha[0][0]) * i / 120, linha[0][1]] for i in range(120)]
    assert conta.salva(ring=[*borda, *linha[1:]]).status_code == 422


def test_gleba_nao_repete_area_mas_pode_encostar_e_cerca_pode_cruzar(conta):
    assert conta.salva().json()["ok"]
    assert "repete área da gleba Café do alto" in conta.salva(name="Milho", ring=box(400, 50, 800, 450)).json()["message"]
    assert conta.salva(name="Milho", ring=box(450, 50, 800, 450)).json()["ok"]
    cerca = conta.salva(name="Cerca", kind="cerca", margin_m=2, ring=box(10, 200, 900, 201), length_m=890, drawing={"points": [[-47, -19]], "width": 1}).json()
    assert cerca["ok"] and cerca["data"]["glebas"][2]["length_m"] == 890 and cerca["data"]["glebas"][2]["area_ha"] == pytest.approx(0.09, abs=0.01)


def test_desconta_so_o_que_cai_na_gleba_sem_contar_duas_vezes(conta):
    partes = [box(400, 100, 500, 200), box(400, 100, 500, 200), box(600, 600, 700, 700)]  # metade fora, repetida e longe
    gleba = conta.salva(uncultivated=partes).json()["data"]["glebas"][0]
    assert gleba["uncultivated_ha"] == pytest.approx(0.5, abs=0.01)


def test_kml_tem_um_contorno_anti_horario_com_11_casas(conta):
    gid = conta.salva(name="Café & <alto>", ring=box(50, 50, 450, 450)[::-1], uncultivated=[box(100, 100, 150, 150)]).json()["id"]
    res = conta.client.get(f"/sisgeo/glebas/{gid}/kml")
    assert 'filename="gleba-cafe-alto.kml"' in res.headers["content-disposition"]
    root = ElementTree.fromstring(res.content)
    assert root.find(".//k:Placemark/k:name", NS).text == "Café & <alto>"
    rings = root.findall(".//k:LinearRing/k:coordinates", NS)
    assert len(rings) == 1 and not root.findall(".//k:innerBoundaryIs", NS)
    points = [p.split(",") for p in rings[0].text.split()]
    assert points[0] == points[-1] and len(points) == 5 and all(len(p) == 3 and len(p[0].split(".")[1]) == 11 and p[2] == "0" for p in points)
    xy = [(float(a), float(b)) for a, b, _ in points]
    assert sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(xy, xy[1:])) > 0


def test_enviada_trava_ate_desfazer(conta):
    gid = conta.salva().json()["id"]
    assert conta.post(f"/sisgeo/glebas/{gid}/enviada").json()["data"]["glebas"][0]["sent_at"]
    assert "já foi enviada" in conta.salva(id=gid).json()["message"]
    assert conta.post(f"/sisgeo/glebas/{gid}/excluir").status_code == 422
    assert not conta.post(f"/sisgeo/glebas/{gid}/enviada", desfazer="1").json()["data"]["glebas"][0]["sent_at"]
    assert conta.salva(id=gid, name="Novo nome").json()["data"]["glebas"][0]["name"] == "Novo nome"
    assert conta.post(f"/sisgeo/glebas/{gid}/excluir").json()["data"]["glebas"] == []


def test_perimetro_trocado_pede_revisao(conta):
    conta.salva()
    menor = {"type": "Polygon", "coordinates": [box(0, 0, 300, 300)]}
    conta.post("/sisgeo/imoveis/salvar", id=conta.id, name="Fazenda Boa Vista", geometry=json.dumps(menor))
    page = conta.client.get(f"/sisgeo/imoveis/{conta.id}/glebas").text
    assert '"fits": false' in page


def test_cliente_tem_pagina_so_com_as_glebas_dele(conta):
    def dados_da(page):
        return json.loads(page.text.split('id="ri-data">', 1)[1].split("</script>", 1)[0])

    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado").json()["id"]
    rui = conta.post("/sisgeo/clientes/salvar", name="Rui Lemos").json()["id"]
    dela = conta.post("/sisgeo/imoveis/salvar", name="Fazenda da Ana", client_id=str(ana), geometry=json.dumps(SQUARE)).json()["id"]
    dele = conta.post("/sisgeo/imoveis/salvar", name="Fazenda do Rui", client_id=str(rui), geometry=json.dumps(SQUARE)).json()["id"]
    for imovel, nome in ((dela, "Café da Ana"), (dele, "Café do Rui")):
        assert conta.post(f"/sisgeo/imoveis/{imovel}/glebas/salvar", dados=json.dumps(dados(name=nome))).json()["ok"]
    conta.salva()  # gleba de um imóvel sem cliente

    page = conta.client.get(f"/sisgeo/clientes/{ana}/glebas")
    lista = dados_da(page)["glebas"]
    assert [(x["name"], x["property_id"], x["fits"]) for x in lista] == [("Café da Ana", dela, True)] and "ring" not in lista[0]
    assert "Café do Rui" not in page.text and "Só as glebas de Ana Prado" in page.text
    # da gleba, a volta é para a página do cliente; sem isso, para o imóvel
    assert f'href="/sisgeo/clientes/{ana}/glebas"' in conta.client.get(f"/sisgeo/imoveis/{dela}/glebas?de=glebas").text
    assert f'href="/sisgeo/imoveis?imovel={dela}"' in conta.client.get(f"/sisgeo/imoveis/{dela}/glebas").text


def test_excluir_imovel_apaga_as_glebas(conta):
    conta.salva()
    assert conta.post(f"/sisgeo/imoveis/{conta.id}/excluir").json()["ok"]
    with conta.sessions() as db:
        assert db.query(AreaGleba).count() == 0


def test_outra_pessoa_nao_ve_nem_mexe(conta):
    gid = conta.salva().json()["id"]
    conta.login(BIA)
    assert conta.client.get(f"/sisgeo/imoveis/{conta.id}/glebas").status_code in (302, 303)
    assert conta.client.get(f"/sisgeo/glebas/{gid}/kml").status_code in (302, 303)
    assert conta.salva().status_code == 422 and conta.post(f"/sisgeo/glebas/{gid}/excluir").status_code == 422


def gpx(points):
    return ("<gpx><trk><trkseg>" + "".join(f'<trkpt lon="{x}" lat="{y}"/>' for x, y in points) + "</trkseg></trk></gpx>").encode()


def test_le_trilha_do_gps(conta):
    assert g.parse_file("cerca.gpx", gpx([[-47 + i * 1e-5, -19 + (i % 2) * 1e-6] for i in range(500)]))["points"].__len__() == 2
    volta = g.parse_file("lavoura.gpx", gpx(box(50, 50, 450, 450)))
    assert volta["kind"] == "area" and len(volta["points"]) == 4
    assert g.parse_file("lavoura.gpx", gpx(box(50, 50, 450, 450)), fence=True)["kind"] == "cerca"
    pacote = io.BytesIO()
    with zipfile.ZipFile(pacote, "w") as z:
        z.writestr("x/trilha.gpx", gpx([[-47, -19], [-46.995, -19]]))
    assert g.parse_file("a.zip", pacote.getvalue())["kind"] == "cerca"
    res = conta.client.post(f"/sisgeo/imoveis/{conta.id}/glebas/arquivo", data={"csrf_token": conta.csrf}, files={"arquivo": ("t.gpx", gpx([[-47, -19], [-46.995, -19]]))})
    assert res.json()["data"]["kind"] == "cerca"


def test_le_o_proprio_kml(conta):
    gid = conta.salva().json()["id"]
    lido = g.parse_file("g.kml", conta.client.get(f"/sisgeo/glebas/{gid}/kml").content)
    assert lido["kind"] == "area" and len(lido["points"]) == 4


@pytest.mark.parametrize(("nome", "corpo"), [("a.gpx", b"<gpx/>"), ("a.gpx", b"nada"), ("a.gpx", b'<!DOCTYPE x [<!ENTITY a "b">]><gpx/>'), ("a.txt", b"oi"), ("a.kml", b""), ("a.zip", b"PK")])
def test_arquivo_ruim_da_mensagem_clara(nome, corpo):
    with pytest.raises(AreaRecordError):
        g.parse_file(nome, corpo)


JSC = "/System/Library/Frameworks/JavaScriptCore.framework/Versions/Current/Helpers/jsc"


@pytest.mark.skipif(not Path(JSC).exists() and not shutil.which("node"), reason="sem interpretador de JavaScript")
def test_contorno_da_tela_passa_na_conferencia_do_servidor(tmp_path):
    """Imóvel inteiro, cerca de um trecho e cerca na divisa toda, em um imóvel com reentrância."""
    casa = [(0.0, 0.0), (900.0, 40.0), (860.0, 500.0), (470.0, 380.0), (420.0, 700.0), (30.0, 640.0)]
    script = tmp_path / "g.js"
    script.write_text((ROOT / "app/static/js/gleba_geo.js").read_text(encoding="utf-8") + f"""
;var say = typeof print === 'function' ? print : console.log, G = globalThis.sfGleba, P = [[{json.dumps(casa)}]];
var S = G.recuo(P, 5), L = G.recuo(P, 2.5), B = G.recuo(P, 2);
say(JSON.stringify([G.contorno(G.marcos(S[0]), S, true), G.cerca([[3, 3], [897, 42]].map((p) => G.prende(p, L, 5).p), L, 1, true, false, B), G.cerca(G.marcos(L[0]), L, 1, true, true, B)].map((r) => r.erro || r.anel || r)));""", encoding="utf-8")
    run = subprocess.run([JSC if Path(JSC).exists() else "node", str(script)], capture_output=True, text=True, timeout=30)
    inteiro, trecho, volta = ([tuple(p) for p in ring] for ring in json.loads(run.stdout))
    for ring, margem in ((inteiro, 5), (trecho, 2), (volta, 2)):
        assert 3 <= len(ring) < g.MAX_POINTS and g.is_simple(ring) and g.keeps_margin(ring, [casa], margem - g.SLACK_M)


@pytest.mark.skipif(not Path(JSC).exists(), reason="jsc só existe no macOS")
def test_desenho_aberto_nao_fecha_sozinho_e_fechar_na_divisa_nao_cruza(tmp_path):
    """Cantos seguidos na borda: a linha aberta não volta ao primeiro; ao fechar, o traço de volta não passa por cima da ida."""
    script = tmp_path / "t.js"
    script.write_text((ROOT / "app/static/js/gleba_geo.js").read_text(encoding="utf-8") + """
const G = globalThis.sfGleba, S = G.recuo([[[[0, 0], [400, 0], [400, 400], [0, 400]]]], 5);
const pts = [[100, 5], [395, 100], [395, 250]];
const l = G.caminho(pts, S, true), c = G.contorno(pts, S, true);
print(JSON.stringify({ fim: l[l.length - 1], inicio: l[0], erro: c.erro, area: G.area(c.anel), simples: G.simples(c.anel), sem: G.caminho([], S, true) }));
""", encoding="utf-8")
    saida = json.loads(subprocess.run([JSC, str(script)], capture_output=True, text=True, check=True).stdout)
    assert saida["inicio"] == [100, 5] and saida["fim"] == [395, 250] and saida["sem"] == []
    assert saida["erro"] == "" and saida["simples"] and saida["area"] > 1000


def test_paginas_do_menu_do_cliente_documentos_contratos_e_analises(conta):
    """Menu do cliente: Documentos, Contratos e Análises no mapa abrem só com os imóveis do cliente; o resumo da análise é da própria conta."""
    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado").json()["id"]
    dela = conta.post("/sisgeo/imoveis/salvar", name="Fazenda da Ana", client_id=str(ana), geometry=json.dumps(SQUARE)).json()["id"]
    for pagina, titulo, ativo in (("documentos", "Documentos", 'href="/sisgeo/clientes/%d/documentos"'), ("contratos", "Contratos", 'href="/sisgeo/clientes/%d/contratos"'),
                                  ("analises", "Análises no mapa", 'href="/sisgeo/clientes/%d/analises"')):
        page = conta.client.get(f"/sisgeo/clientes/{ana}/{pagina}")
        assert page.status_code == 200 and f"{titulo} · " in page.text and "data-pag" in page.text and ativo % ana in page.text
        assert "Fazenda da Ana" in page.text and "Fazenda Boa Vista" not in page.text
    assert '"geometries"' in conta.client.get(f"/sisgeo/clientes/{ana}/analises").text
    sem = conta.client.get(f"/sisgeo/imoveis/{dela}/analise-resumo").json()
    assert sem["ok"] and sem["data"]["tem"] is False and sem["data"]["perimetro"] is True
    assert conta.client.get("/sisgeo/imoveis/999999/analise-resumo").status_code == 422
    conta.login("outra@example.com")
    assert conta.client.get(f"/sisgeo/imoveis/{dela}/analise-resumo").status_code in (303, 403, 422)


def test_laudos_do_cliente_usa_a_pagina_nova_e_a_lista_geral_continua(conta):
    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado").json()["id"]
    page = conta.client.get(f"/sisgeo/clientes/{ana}/laudos").text
    assert "sisgeo_cliente_laudos.js" in page and '"report_shapes"' in page and "data-pag" in page
    geral = conta.client.get("/sisgeo/laudos").text
    assert "sisgeo_cliente_laudos.js" not in geral and "data-pag" not in geral


def test_avaliacao_do_imovel_fica_dentro_do_menu_do_cliente(conta):
    """Desenho aprovado: a Avaliação abre com o Menu do cliente (Imóveis › Avaliação) e volta para os imóveis dele."""
    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado").json()["id"]
    dela = conta.post("/sisgeo/imoveis/salvar", name="Fazenda da Ana", client_id=str(ana), geometry=json.dumps(SQUARE)).json()["id"]
    sem_cliente = conta.post("/sisgeo/imoveis/salvar", name="Sítio Sem Dono", geometry=json.dumps(SQUARE)).json()["id"]
    page = conta.client.get(f"/sisgeo/imoveis/{dela}/avaliacao").text
    assert 'data-cm' in page and "ver resumo" in page and f"/sisgeo/clientes/{ana}/imoveis?imovel={dela}" in page
    assert 'class="cm-tab is-on"' in page and "data-cm-aval" in page
    assert "data-cm" not in conta.client.get(f"/sisgeo/imoveis/{sem_cliente}/avaliacao").text


def test_resumo_do_cliente_tem_menu_e_dados_do_cadastro_para_copiar(conta):
    """Resumo do cliente no Menu do cliente: menu ⋯ (Editar, Novo imóvel, Copiar tudo, Excluir) e cada dado do cadastro com botão de copiar."""
    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado", document="12345678909", birth_date="12/03/1970",
                     marital_status="Casada", spouse_name="João Prado").json()["id"]
    page = conta.client.get(f"/sisgeo/clientes/{ana}/imoveis").text
    assert "data-cm-mn-bt" in page and f"/sisgeo/clientes?ficha={ana}&amp;editar=1" in page and f"/sisgeo/clientes?ficha={ana}&amp;excluir=1" in page
    assert f"/sisgeo/imoveis/novo?cliente={ana}" in page and "data-cm-copy-tudo" in page
    assert 'data-cm-copy="12/03/1970"' in page and 'data-cm-copy="Casada"' in page and 'data-cm-copy="João Prado"' in page
    assert "Estado civil: Casada" in page
    # Editar cadastro abre o formulário na própria página: os dados do cliente e o que carregar vão junto
    assert "data-cm-editar" in page and "data-cm-cliente" in page and "/static/js/sisgeo_imovel.js" in page and 'data-csrf="' in page


def test_cadastro_do_imovel_guarda_livro_folha_e_data_do_registro(conta):
    """Livro, folha e data do registro no cadastro do imóvel vão para a linha da matrícula, que o contrato de cessão usa."""
    pid = conta.post("/sisgeo/imoveis/salvar", name="Fazenda Água Limpa", registration="1.234", registry_office="Cartório de Piatã",
                     registration_book="2-T", registration_sheet="88", registration_date="20/03/2017").json()["id"]
    p = next(x for x in conta.post("/sisgeo/imoveis/salvar", id=str(pid), registration="1.235").json()["data"]["properties"] if x["id"] == pid)
    assert p["parcels"] == [{"name": "", "registration": "1.235", "book": "2-T", "sheet": "88", "date": "20/03/2017", "office": "Cartório de Piatã"}]
    assert (p["registration_book"], p["registration_sheet"], p["registration_date"]) == ("2-T", "88", "20/03/2017")
    erro = conta.post("/sisgeo/imoveis/salvar", id=str(pid), registration_date="2017")
    assert erro.status_code == 422 and "data do registro" in erro.json()["message"]


def test_pagina_inicial_e_o_painel_dos_clientes(conta):
    """Clientes virou Painel: números do painel junto da lista, paginação padrão e a ficha antiga leva à página do cliente."""
    import json as _json

    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado", document="12345678909").json()["id"]
    page = conta.client.get("/sisgeo/clientes").text
    assert "data-pn" in page and "/static/js/sisgeo_painel.js" in page
    assert "Painel" in page and "data-cl-pg" in page and '<option value="100">100</option>' in page
    data = _json.loads(page.split('id="ri-data">', 1)[1].split("</script>", 1)[0])
    painel = data["painel"]
    assert set(painel) == {"avaliados", "clientes_novos_mes", "uso", "atividade"}
    assert painel["clientes_novos_mes"] == 1 and painel["avaliados"] == [] and painel["uso"]["grupos"] == []
    assert painel["atividade"][0]["texto"] == "Novo cliente cadastrado" and painel["atividade"][0]["quem"] == "Ana Prado"
    # a ficha do cliente agora é a página dele; editar e excluir continuam abrindo por cima do painel
    ir = conta.client.get(f"/sisgeo/clientes?ficha={ana}", follow_redirects=False)
    assert ir.headers["location"] == f"/sisgeo/clientes/{ana}/imoveis"
    assert conta.client.get(f"/sisgeo/clientes?ficha={ana}&editar=1", follow_redirects=False).status_code == 200


def test_menu_laudos_divide_uso_do_solo_e_avaliacao(conta):
    """Menu Laudos do cliente: Gerar laudo dividido entre uso do solo e avaliação do imóvel."""
    ana = conta.post("/sisgeo/clientes/salvar", name="Ana Prado", document="12345678909").json()["id"]
    farm = conta.post("/sisgeo/imoveis/salvar", name="Fazenda da Ana", client_id=str(ana), geometry=json.dumps(SQUARE)).json()["id"]
    page = conta.client.get(f"/sisgeo/clientes/{ana}/laudos").text
    pop = page.split('id="cm-p-laudos"', 1)[1].split('id="cm-p-contratos"', 1)[0]
    assert 'class="cm-sep"' in pop and "Gerar laudo" in pop
    assert "Laudo de uso do solo" in pop and f"/sisgeo?imovel={farm}&amp;gerar=laudo" in pop
    assert "Laudo de avaliação" in pop and f'href="/sisgeo/imoveis/{farm}/avaliacao" data-cm-aval' in pop


def test_pagina_laudos_carrega_o_botao_dividido():
    """Página Laudos do cliente: o botão Gerar laudo abre as duas opções (uso do solo e avaliação)."""
    from pathlib import Path

    js = Path("app/static/js/sisgeo_cliente_laudos.js").read_text(encoding="utf-8")
    assert "data-lc-gera" in js and "Laudo de uso do solo" in js and "Laudo de avaliação" in js
    assert "/sisgeo/imoveis/${fp.id}/avaliacao" in js and "Cadastre um imóvel primeiro" in js
