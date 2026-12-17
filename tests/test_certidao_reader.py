"""Leitor da certidão de inteiro teor. Textos 100% fictícios (o repositório é público)."""
from datetime import date

from app.services import certidao_reader as cr

# certidão em prosa, sem georreferenciamento (formato de cartório antigo)
PROSA = """REPÚBLICA FEDERATIVA DO BRASIL
CARTÓRIO DO REGISTRO DE IMÓVEIS DA COMARCA DE VILA SERENA - BA
CERTIDÃO DE INTEIRO TEOR
MATRÍCULA Nº 10.001 LIVRO 2-AB FOLHA 114
IMÓVEL: Uma área de terras rurais com 229,4120 ha (duzentos e vinte e nove hectares), denominada Fazenda Lagoa Serena, situada no município de Vila Serena - BA,
confrontando ao norte com terras de Fazenda Boa Vista; ao sul com a Estrada Vicinal Serena–Malhada; ao leste com o Rio Claro; e ao oeste com Fazenda Santa Rita.
Proprietário: JOSÉ ANTÔNIO FICTÍCIO DA SILVA, brasileiro, casado com MARIA FICTÍCIA, CPF 111.222.333-96, residente na Rua das Flores, 10, Vila Serena.
Matrícula aberta em 25/02/1987.
R-1/M10.001 - Em 25/02/1987. COMPRA E VENDA. Transmitente: PEDRO FICTÍCIO. Adquirente: JOSÉ ANTÔNIO FICTÍCIO DA SILVA. Preço Cz$ 100.000,00.
R-12/M10.001 - Em 14/03/2009. FORMAL DE PARTILHA. Adquirentes: ANTÔNIO FICTÍCIO LIMA e MARIA CLARA FICTÍCIA, na proporção de 50% cada.
AV-9/M10.001 - Em 10/05/2012. RESERVA LEGAL. Averba-se a reserva legal de 46,0000 ha conforme termo do órgão ambiental.
R-15/M10.001 - Em 02/04/2012. HIPOTECA CEDULAR DE 1º GRAU. Cédula Rural Pignoratícia nº 40/00877-1, emitida em 02/04/2012, no valor de R$ 180.000,00,
em favor do BANCO DO BRASIL S.A., vencimento final em 02/04/2016.
R-19/M10.001 - Em 20/07/2015. HIPOTECA CEDULAR DE 1º GRAU. Cédula Rural Hipotecária nº 118/2015, no valor de R$ 410.000,00, credor BANCO DO NORDESTE DO BRASIL S.A.,
vencimento em 20/07/2020.
AV-21/M10.001 - Em 05/06/2016. CANCELAMENTO. Fica cancelada a hipoteca do R-15, Cédula Rural Pignoratícia nº 40/00877-1, por quitação.
R-24/M10.001 - Em 23/04/2019. HIPOTECA CEDULAR DE 2º GRAU. Cédula Rural Hipotecária nº 118/2019, valor R$ 292.000,00, credor Banco do Nordeste do Brasil S.A.,
vencimento em 25/04/2020.
AV-27/M10.001 - Em 11/11/2021. BAIXA. Cancela-se a hipoteca registrada sob o R-18, Cédula Rural Hipotecária nº 118/2015, por quitação.
R-28/M10.001 - Em 12/05/2022. HIPOTECA CEDULAR DE 1º GRAU. Cédula Rural Pignoratícia e Hipotecária nº 40/01234-5, emitida em 12/05/2022, valor de R$ 850.000,00,
credor BANCO DO BRASIL S.A., vencimento em 12/05/2028.
AV-29/M10.001 - Em 02/02/2024. ADITIVO à Cédula Rural Pignoratícia e Hipotecária nº 40/01234-5 do R-28, prorrogando o vencimento para 12/05/2030.
R-30/M10.001 - Em 12/05/2022. PENHOR CEDULAR da safra de café 2022/2023, Cédula Rural Pignoratícia nº 40/01234-5, credor Banco do Brasil S.A.
R-31/M10.001 - Em 03/08/2024. ALIENAÇÃO FIDUCIÁRIA. Cédula de Crédito Bancário nº 2024/0871. CREDOR: SICOOB CREDIVALE. VALOR DA DÍVIDA: R$ 320.000,00.
VENCIMENTO FINAL: 03/08/2029. VALOR DO IMÓVEL PARA LEILÃO: R$ 410.000,00.
CERTIFICO que sobre o imóvel constam os ônus dos R-24, R-28 e R-31. Vila Serena, 28 de novembro de 2026.
"""

# certidão georreferenciada, em blocos com rótulo
GEO = """REGISTRO DE IMÓVEIS DE SERRA AZUL - BA
MATRÍCULA: 2.750   FICHA: 01   CNM: 123456.2.0002750-11   LIVRO 2
IMÓVEL: Fazenda Riacho Fundo, zona rural do município de Serra Azul (BA), com área de 312ha 45a 10ca.
Inicia-se a descrição deste perímetro no vértice QXRT-M-0101, de coordenadas Long: -43,100000, Lat: -14,100000;
deste, segue confrontando com CNS: 00.745-0 | Mat. 2.508 | FAZENDA BOA VISTA, com azimute 90°00' e distância de 1.200,50 m até o vértice QXRT-M-0102;
deste, segue confrontando com CNS: 00.745-0 | Mat. 2.508 | FAZENDA BOA VISTA, com azimute 180°00' e distância de 641,50 m até o vértice QXRT-M-0103;
deste, segue confrontando com Rio Claro, com azimute 270°00' e distância de 2.116,00 m até o vértice QXRT-P-0104;
deste, segue confrontando com Estrada Municipal, com azimute 0°00' e distância de 904,00 m até o vértice QXRT-V-0105.
CERTIFICAÇÃO INCRA: 3f2a9c10-1111-2222-3333-44445555b71e. CCIR: 950.123.456.789-0.
DATA DA ABERTURA: 05/03/2026.
R.01-2.750 – Serra Azul, 05/03/2026 – COMPRA E VENDA. TRANSMITENTES: [pessoa]. ADQUIRENTES: [pessoa].
R.02-2.750 – Serra Azul, 10/04/2026 – HIPOTECA. Contrato nº 77/2026, credor Cresol, valor R$ 90.000,00, vencimento 10/04/2031.
CERTIFICO que o imóvel possui ônus convencional conforme R-2.
"""


def test_prosa_abertura_e_atos():
    r = cr.parse([PROSA], today=date(2026, 12, 15))
    assert r["matricula"] == "10.001"
    assert r["livro_folha"] == "Livro 2-AB · fl. 114"
    assert r["aberta_em"] == "25/02/1987"
    assert r["denominacao"] == "Fazenda Lagoa Serena"
    assert r["municipio"] == "Vila Serena (BA)"
    assert r["area_ha"] == 229.412
    assert not r["georreferenciada"]
    assert r["lados"]["norte"] == "Fazenda Boa Vista" and r["lados"]["leste"] == "Rio Claro" and r["lados"]["sul"] == "Estrada Vicinal Serena–Malhada"
    assert r["transmissao"]["ref"] == "R-12"
    assert r["rl"]["ref"] == "AV-9"


def test_prosa_onus_situacao_baixa_pela_cedula_e_aditivo():
    r = cr.parse([PROSA], today=date(2026, 12, 15))
    by = {o["ref"]: o for o in r["onus"]}
    assert by["R-15"]["situacao"] == "baixada" and by["R-15"]["baixa"] == "AV-21 em 2016"
    assert by["R-19"]["situacao"] == "baixada"  # a AV-27 cita o R-18, mas a cédula é do R-19
    assert any("AV-27" in a and "R-18" in a and "R-19" in a for a in r["avisos"])
    assert by["R-24"]["situacao"] == "vencida" and by["R-24"]["credor"] == "Banco do Nordeste"
    assert by["R-24"]["tipo"] == "Hipoteca cedular de 2º grau"
    assert by["R-28"]["vencimento"] == "12/05/2030" and by["R-28"]["aditivos"] == ["AV-29"] and by["R-28"]["valor_num"] == 850000.0
    assert by["R-30"]["safra"] and by["R-30"]["tipo"] == "Penhor de safra"
    assert by["R-31"]["tipo"] == "Alienação fiduciária" and by["R-31"]["credor"] == "Sicoob" and by["R-31"]["leilao"] == "R$ 410.000,00"
    assert by["R-31"]["valor"] == "R$ 320.000,00" and by["R-31"]["situacao"] == "vigor"
    assert cr.fecho_check(r)["ok"]


def test_georreferenciada():
    r = cr.parse([GEO], today=date(2026, 12, 15))
    assert r["matricula"] == "2.750" and r["cnm"] == "123456.2.0002750-11"
    assert r["georreferenciada"] and r["vertices"] == 5
    assert r["certificacao"] == "3f2a9c10-1111-2222-3333-44445555b71e"
    assert r["area_ha"] == 312.451
    assert r["municipio"] == "Serra Azul (BA)" and r["denominacao"] == "Fazenda Riacho Fundo"
    boa = r["confrontantes"][0]
    assert boa["mat"] == "2.508" and boa["trechos"] == 2 and round(boa["metros"], 1) == 1842.0
    assert [c["nome"] for c in r["confrontantes"]][1:] == ["Rio Claro", "Estrada Municipal"]
    assert r["aberta_em"] == "05/03/2026"
    assert [o["ref"] for o in r["onus"]] == ["R-2"] and r["onus"][0]["credor"] == "Cresol"
    assert cr.fecho_check(r)["ok"]


def test_mask_tira_dados_pessoais_e_mantem_banco():
    s = cr.mask("Emitente: JOSÉ ANTÔNIO FICTÍCIO DA SILVA, casado com Maria Fictícia, CPF 111.222.333-96, residente na Rua X, credor Banco do Nordeste do Brasil S.A.")
    assert "JOSÉ" not in s and "111.222" not in s and "Rua X" not in s and "Maria" not in s
    assert "Banco do Nordeste do Brasil" in s


def test_ia_so_completa_o_que_falta():
    texto = PROSA.replace("valor R$ 292.000,00, credor Banco do Nordeste do Brasil S.A.,", "valor ilegível,")
    pages = [texto]
    r = cr.parse(pages, today=date(2026, 12, 15))
    enviado = []

    def fake(snippet):
        enviado.append(snippet)
        return [{"ref": "R-24", "credor": "Banco do Nordeste", "valor": "R$ 292.000,00", "cedula": "[NOME]"}]
    assert cr.fill_with_ai(r, pages, fake) == 1
    o = next(x for x in r["onus"] if x["ref"] == "R-24")
    assert o["ia"] and o["valor_num"] == 292000.0 and o["credor"] == "Banco do Nordeste"
    assert "R-24" in enviado[0] and "111.222" not in enviado[0]


def test_arquivo_errado():
    try:
        cr.text_pages(b"oi", "text/plain")
    except cr.CertidaoError as exc:
        assert "PDF" in str(exc)
    else:
        raise AssertionError


# ---- vencimento (casos reais de cartório, textos fictícios)
from datetime import date as _d  # noqa: E402


def test_vencimento_pega_a_parcela_final_e_nao_a_primeira():
    b = ("R-28-5422 - CÉDULA RURAL PIGNORATÍCIA E HIPOTECÁRIA nº 40/01234-5, emitida em 09/12/2021, no valor de R$ 850.000,00, "
         "pagável em 2 parcelas anuais, vencendo-se a primeira em 01/11/2021 e a última em 01/11/2022. Registrado em 15/12/2021.")
    assert cr._formaliz(b) == _d(2021, 12, 9)
    assert cr._due(b, _d(2021, 12, 9)) == _d(2022, 11, 1)


def test_vencimento_com_ano_com_ponto_e_por_extenso():
    assert cr._due("vencimento final em 01.11.2.022, Dou fé, 10/01/2023") == _d(2022, 11, 1)
    assert cr._due("com vencimento em 1º de novembro de 2.022.") == _d(2022, 11, 1)
    assert cr._due("vencível no dia primeiro de novembro de dois mil e vinte e dois") == _d(2022, 11, 1)
    assert cr._due("vencimento: trinta e um (31) de outubro de dois mil e trinta") == _d(2030, 10, 31)


def test_aditivo_fica_com_a_data_nova():
    b = "AV-29-5422 - ADITIVO. Prorroga o vencimento da cédula nº 40/01234-5 de 01/11/2021 para 01/11/2022. Planalto, 20/10/2021."
    assert cr._due(b, _d(2021, 12, 9), aditivo=True) == _d(2022, 11, 1)
    b2 = "AV-30 - Fica alterado o vencimento final, passando a ser 15/06/2027, conforme aditivo datado de 02/03/2024."
    assert cr._due(b2, aditivo=True) == _d(2027, 6, 15)


def test_vencimento_antes_da_cedula_vira_aviso():
    o = {"ref": "R-28", "data": "09/12/2021", "vencimento": "01/11/2021", "pg": 3}
    avisos: list[str] = []
    cr._confere_datas(o, avisos)
    assert o["vencimento"] == "" and "antes da formalização" in avisos[0]


def test_numero_de_contrato_e_avencas_nao_viram_vencimento():
    assert cr._due("contrato de arrendamento e outras avenças, datado de 26/04/2010, contrato n° 509/12/2010") is None


def test_formalizacao_ignora_documento_de_identidade_e_a_certidao():
    b = ("R-4 - ALIENAÇÃO FIDUCIÁRIA. Fulano, RG nº 123, emitido(a) por SSP BA em 08/02/2023. Protocolo em 16/11/2026. "
         "Cédula de Crédito Bancário nº 99/1, emitida em 05/11/2026, vencimento final: 19/10/2036. Certidão expedida em 07/12/2026.")
    assert cr._formaliz(b) == _d(2026, 11, 5)
    assert cr._due(b, cr._formaliz(b)) == _d(2036, 10, 19)


def test_r28_vencimento_entre_parenteses_com_erro_do_cartorio():
    # mesmo formato da matrícula real (nomes e documentos trocados): o "(vencimento em ... 2021)" está errado no próprio
    # cartório; valem as parcelas, e a última é 01/11/2022
    b = ("R-28/M-5.422 - REGISTRO DE CÉDULA RURAL PIGNORATÍCIA E HIPOTECÁRIA - Protocolo 29.543 - Em 09 de dezembro de 2021. "
         "Cédula nº 000.111.222 (vencimento em 01 de novembro de 2021), emitida em 08 de dezembro de 2021, na cidade de Guanambi – Bahia. "
         "O financiado FULANO DE TAL, brasileiro, maior, agricultor, portador da CI nº 11111111 SSP/BA, dou em hipoteca cedular de 4º grau "
         "em favor de BANCO DO BRASIL S.A., para garantia de seu crédito no valor de R$ 1.198.395,00 pagável do seguinte modo: Em 4 (quatro) "
         "parcelas anuais e sucessivas, vencendo-se a primeira em 01/08/2022; 01/09/2022; 01/10/2022 e a última em 01/11/2022. "
         "Garantia: penhor da colheita de algodão período de outubro de 2021 a agosto/2021. Carinhanha, 09 de dezembro de 2021.")
    assert cr._formaliz(b) == _d(2021, 12, 8)
    assert cr._due(b, cr._formaliz(b)) == _d(2022, 11, 1)


def test_arrendamento_no_cartorio_de_hipotecas_nao_vira_hipoteca():
    b = ("R-1-1234 - Cartório de Registro de Imóveis, Hipotecas da Comarca de Caetité-BA. Teor: contrato de arrendamento de imóvel rural "
         "e outras avenças, datado de 26/04/2010, com prazo de 25 anos, com início em 26/04/2010 e término em 25/04/2035.")
    assert cr._classify(b) == "onus"
    assert cr._onus_type(b) == ("Arrendamento", False)
    assert cr._due(b, cr._formaliz(b)) == _d(2035, 4, 25)
    h = "R-5-1234 - Cartório de Registro de Imóveis e Hipotecas. HIPOTECA de 1º grau em favor do Banco do Brasil, vencimento em 20/03/2030."
    assert cr._onus_type(h)[0] == "Hipoteca de 1º grau"
    assert cr._classify("AV-7 - Cartório de Registro de Imóveis e Hipotecas. Averbação de construção de casa sede.") == "outro"


BAIXA_TROCADA = """REGISTRO DE IMÓVEIS DE SERRA AZUL - BA
CERTIDÃO DE INTEIRO TEOR da Matrícula sob o n.º 7.777, cujo teor é o seguinte: Imóvel rural com a área de 300,0ha.
R-1/M7.777, feito em 20/02/1987. Por compra o imóvel foi transferido para Fazenda Exemplo Ltda. Valor Cz$2.000.000,00.
R-2/M7.777, feito em 11/11/1988, da Cédula Rural Pig. e Hipotecária n.º 88/00111-4, dado em Hipoteca Cedular de 1º grau,
Financiador Banco do Brasil S/A., contrato no valor de Cz$6.000.000,00, com vencimento para 31/07/1989;
R-3/M7.777, feito em 1º/12/1988, da Cédula Rural Pig. e Hipotecária n.º 88/00222-9, dado em Hipoteca Cedular de 2º grau,
Financiador Banco do Brasil S/A., contrato no valor de Cz$9.000.000,00, com vencimento para 31/07/1989;
Av-4/M7.777, feita em 02 de setembro de 1991: Banco do Brasil S/A. autorizamos promover a baixa do registro do instrumento
de crédito: prefixo n.º 88/00111-4. Valor Cz$6.000.000,00; R-1/M7.777, fls. 231, livro 2-S.
Av-5/M7.777, feita em 02/09/1991: Banco do Brasil S/A. autorizamos promover a baixa do registro de instrumento de crédito:
Reg. n.º R-2/M7.777, fls. 231 livro 2-S; prefixo n.º 88/00222-
9, Valor Cz$9.000.000,00.
R-6/M7.777, feito em 27 de junho de 1996, da Escritura Pública de Abertura de
Crédito, que tem como Creditador o Banco do Nordeste do Brasil S/A, crédito do valor R$100.000,00;
Av-7/M7.777 - AVERBAÇÃO DE BAIXA DE GARANTIA - Instrumento Particular de Quitação do Banco do Nordeste do Brasil S/A,
comprobatório da liquidação do débito referente à Escritura Pública de Abertura de Crédito, registrada sob o n° R-6/M-7.777.
R-8/M 7.777 – Em 30 de Setembro de 2022 - HIPOTECA - Vencimento em 06 de Novembro de 2023. CÉDULA DE CRÉDITO
PIGNORATÍCIA E HIPOTECÁRIA, Contrato 092.000.651. Valor: R$ 700.000,00, concedeu, em hipoteca cedular de
6.º (Sexto) grau e sem concorrência de terceiros o imóvel ao CREDOR: BANCO DO BRASIL S.A. PENHOR PRIMEIRO GRAU – COLHEITA DE MANGA.
"""


def test_baixa_com_registro_citado_errado_casa_pela_cedula_e_grau_por_extenso():
    r = cr.parse([BAIXA_TROCADA], today=date(2026, 12, 15))
    o = {x["ref"]: x for x in r["onus"]}
    assert o["R-2"]["cedula"] == "Cédula Rural nº 88/00111-4" and o["R-2"]["baixa"].startswith("AV-4")
    assert o["R-3"]["situacao"] == "baixada" and o["R-3"]["baixa"].startswith("AV-5")  # número da cédula quebrado na linha
    assert o["R-6"]["tipo"] == "Abertura de crédito com garantia" and o["R-6"]["baixa"].startswith("AV-7")
    assert o["R-8"]["tipo"] == "Hipoteca cedular de 6º grau" and o["R-8"]["cedula"] == "Contrato nº 092.000.651"
    assert not any("não casou" in a for a in r["avisos"])
    assert any("AV-5 cita o R-2, mas a cédula é do R-3" in a for a in r["avisos"])
    assert cr._cedula("contrato no valor de Cz$9.000.000,00") == ("", "")


def test_baixa_guarda_onde_esta_na_certidao():
    r = cr.parse([PROSA[:PROSA.index("AV-21")], PROSA[PROSA.index("AV-21"):]], today=date(2026, 12, 15))
    by = {o["ref"]: o for o in r["onus"]}
    b = by["R-15"]
    assert (b["baixa_ref"], b["baixa_pg"], b["baixa_data"], b["baixa_motivo"], b["baixa_aviso"]) == ("AV-21", 2, "05/06/2016", "por quitação", "")
    assert by["R-19"]["baixa_ref"] == "AV-27" and by["R-19"]["baixa_aviso"] == "A AV-27 cita o R-18; a cédula é do R-19"
    assert "baixa_ref" not in by["R-24"]


def test_livro_folha_e_data_do_registro_vao_para_o_cadastro():
    """Livro e folha separados, e a data do registro (ato que transmitiu aos atuais proprietários) preenchem o cadastro só onde está vazio."""
    from types import SimpleNamespace

    from app.services.area_records import fill_registry_from_certidao, registry_fields

    r = cr.parse([PROSA], today=date(2026, 12, 15))
    assert (r["livro"], r["folha"]) == ("2-AB", "114")
    assert r["transmissao"]["data"] == "14/03/2009"
    vazio = SimpleNamespace(registration="", registry_office="", parcels=None)
    assert fill_registry_from_certidao(vazio, r)
    assert vazio.registration == "10.001" and "VILA SERENA" in vazio.registry_office
    assert registry_fields(vazio) == {"registration_book": "2-AB", "registration_sheet": "114", "registration_date": "14/03/2009"}
    digitado = SimpleNamespace(registration="10001", registry_office="Cartório de Vila Serena",
                               parcels=[{"name": "", "registration": "10001", "book": "2-X", "sheet": "", "date": "", "office": "Cartório de Vila Serena"}])
    fill_registry_from_certidao(digitado, r)
    assert registry_fields(digitado) == {"registration_book": "2-X", "registration_sheet": "114", "registration_date": "14/03/2009"}


def test_matricula_na_linha_de_baixo_entre_tracos_e_vizinho_com_matricula():
    """Cabeçalho em caixas ("MATRÍCULA" e, embaixo, "- 4321 -") e memorial citando a matrícula do vizinho antes dos atos."""
    texto = """LIVRO Nº 2 - REGISTRO GERAL
REGISTRO DE IMÓVEIS DE PIATÃ - BA
MATRÍCULA
- 4321 -
FICHA
- 1 - FRENTE
IMÓVEL: Fazenda Água Limpa, zona rural do município de Piatã, Estado da Bahia, com área de 48,5000 ha.
deste, segue confrontando com CNS: 00.111-0 | Mat. 2508 | FAZENDA BOA ESPERANÇA, com azimute 90°00' e distância de 100,00 m;
R.01-4.321 – Piatã, 12/03/1998 – COMPRA E VENDA. ADQUIRENTE: [pessoa].
AV.02-4.321 – Piatã, 10/06/2022 – ALTERAÇÃO DE DENOMINAÇÃO.
"""
    assert cr.parse([texto])["matricula"] == "4321"
    sem_cabecalho = texto.replace("MATRÍCULA\n- 4321 -\n", "")
    assert cr.parse([sem_cabecalho])["matricula"] == "4.321"  # os atos repetem 4.321: o vizinho (2508) não ganha


def test_alteracao_de_denominacao_fica_com_o_nome_novo_mesmo_citando_o_antigo_antes():
    base = """REGISTRO DE IMÓVEIS DE PIATÃ - BA
MATRÍCULA Nº 4.321
IMÓVEL: uma propriedade rural denominada de FAZENDA TAQUARAL (GLEBA 5) - B, situada no município de Piatã, Estado da Bahia, com área de 48,5000 ha.
R.01-4.321 – Piatã, 12/03/2026 – COMPRA E VENDA. ADQUIRENTE: [pessoa].
"""
    jeitos = [
        "AV.02-4.321 – Piatã, 25/06/2026 – AVERBAÇÃO DE ALTERAÇÃO DA DENOMINAÇÃO DO IMÓVEL RURAL – Faço a presente averbação para constar que o imóvel da presente Matrícula passou a denominar-se FAZENDA ÁGUA LIMPA. CUSTAS: foi pago o DAJE nº 1.",
        "AV.02-4.321 – Piatã, 25/06/2026 – Protocolo nº 9.999, de 20/06/2026 – A requerimento do proprietário, o imóvel denominado FAZENDA TAQUARAL (GLEBA 5) - B passou a ser denominado FAZENDA ÁGUA LIMPA, conforme requerimento.",
        "AV.02-4.321 – Piatã, 25/06/2026 – ALTERAÇÃO DE DENOMINAÇÃO. A Fazenda Taquaral (Gleba 5) - B passa a se denominar \"Fazenda Água Limpa\".",
    ]
    for av in jeitos:
        assert cr.parse([base + av])["denominacao"] == "Fazenda Água Limpa", av


def test_leitura_com_outra_matricula_nao_vira_segunda_matricula_do_imovel():
    """Uma certidão lida com o número errado (ex.: o do vizinho) não acrescenta matrícula ao cadastro nem ao laudo."""
    from types import SimpleNamespace

    from app.services.area_records import fill_registry_from_certidao

    r = cr.parse([PROSA], today=date(2026, 12, 15))
    imovel = SimpleNamespace(registration="2.750", registry_office="Cartório de Vila Serena",
                             parcels=[{"name": "", "registration": "2.750", "book": "", "sheet": "", "date": "", "office": "Cartório de Vila Serena"}])
    fill_registry_from_certidao(imovel, r)  # a leitura achou 10.001
    assert [p["registration"] for p in imovel.parcels] == ["2.750"] and imovel.registration == "2.750"
    sem_linhas = SimpleNamespace(registration="2750", registry_office="", parcels=None)
    fill_registry_from_certidao(sem_linhas, r)
    assert sem_linhas.parcels is None
