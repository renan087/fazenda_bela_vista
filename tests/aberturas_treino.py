"""Treino da leitura da abertura da matrícula (o começo da certidão, antes dos atos): situações fictícias em que cada
cartório escreve de um jeito, erra ou o PDF vem escaneado, com o que o SiSGeo tem de mostrar. Tudo inventado.

Cada caso: id, o que testa, as páginas e o esperado (só os campos que importam): matricula, cnm, denominacao, municipio,
area_ha (com tolerância de 0,01), livro_folha, aberta_em, ccir, car, certificacao, georreferenciada, vertices,
confrontantes (nomes, na ordem), confrontante_metros {nome: metros}, lados {lado: começo do texto}, avisos_contem.
"""

from __future__ import annotations

TOPO = "REPÚBLICA FEDERATIVA DO BRASIL\nCARTÓRIO DO REGISTRO DE IMÓVEIS DA COMARCA DE SERRA AZUL - BA\nCERTIDÃO DE INTEIRO TEOR\n"
ATO = "\nR-1/M-{m} - COMPRA E VENDA - Em 10/03/1995, por escritura pública, o imóvel foi transferido para João Exemplo. Valor R$ 100.000,00.\n"


def mat(cabeca: str, abertura: str, m: str = "4.321", atos: str = "") -> str:
    return TOPO + cabeca.strip() + "\n" + abertura.strip() + ATO.format(m=m) + atos


MEMORIAL = """Inicia-se a descrição deste perímetro no vértice ABCD-M-0001, de coordenadas Long: -41,100000, Lat: -14,900000;
deste, segue confrontando com CNS: 01.234-5 | Mat. 3.001 | FAZENDA PEDRA BRANCA, com azimute 90°00' e distância de 800,00 m até o vértice ABCD-M-0002;
deste, segue confrontando com Rio das Pedras, com azimute 180°00' e distância de 650,25 m até o vértice ABCD-P-0003;
deste, segue confrontando com CNS: 01.234-5 | Mat. 3.150 | SÍTIO CAPIM VERDE, com azimute 270°00' e distância de 790,00 m até o vértice ABCD-M-0004;
deste, segue confrontando com Estrada Vicinal, com azimute 0°00' e distância de 640,00 m até o vértice ABCD-M-0001."""

CASOS: list[dict] = [
    # ------------------------------------------------------------------ área
    {"id": "area_com_acento_ha", "o_que": "Cartório escreve 'há' com acento no lugar de 'ha'",
     "texto": mat("MATRÍCULA Nº 4.321 - LIVRO 2-T - FOLHA 88", "IMÓVEL: Fazenda Água Limpa, com área de 145,3200 há, situada no município de Serra Azul - BA."),
     "esperado": {"area_ha": 145.32, "denominacao": "Fazenda Água Limpa", "municipio": "Serra Azul (BA)"}},

    {"id": "area_em_has", "o_que": "Área escrita '87,5 has'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Sítio Bela Vista, com 87,5 has, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 87.5}},

    {"id": "area_ha_a_ca_com_pontos", "o_que": "Área no formato antigo '29.04.50 ha' (hectares, ares e centiares)",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Pau d'Arco, medindo 29.04.50 ha (vinte e nove hectares, quatro ares e cinquenta centiares), no município de Serra Azul - BA."),
     "esperado": {"area_ha": 29.045}},

    {"id": "area_ha_a_ca_por_extenso_com_virgulas", "o_que": "Área '312 ha, 45 a, 10 ca'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Riacho Seco, com área de 312 ha, 45 a, 10 ca, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 312.451}},

    {"id": "area_em_metros_quadrados", "o_que": "Área só em metros quadrados",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Chácara Recanto Verde, com área de 48.400,00 m² (quarenta e oito mil e quatrocentos metros quadrados), no município de Serra Azul - BA."),
     "esperado": {"area_ha": 4.84}},

    {"id": "area_em_tarefas", "o_que": "Área em tarefas (medida da Bahia: 1 tarefa = 4.356 m²)",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Tabuleiro, com 100 (cem) tarefas de terra, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 43.56}, "avisos_contem": ["tarefa"]},

    {"id": "area_em_alqueires", "o_que": "Área em alqueires, com o tipo escrito",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Sítio Santa Luzia, com 10 (dez) alqueires paulistas, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 24.2}, "avisos_contem": ["alqueire"]},

    {"id": "area_total_depois_da_reserva", "o_que": "Abertura cita a reserva legal antes da área total",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Serrote, sendo 40,0000 ha de reserva legal, perfazendo a área total de 200,0000 ha, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 200.0}},

    {"id": "area_do_cadastro_do_incra_nao_conta", "o_que": "Depois da área vêm os cadastros do INCRA com outra 'área total' e a fração mínima",
     "texto": mat("MATRÍCULA Nº 4.321", "Imóvel de uma propriedade com a área de 533,0ha (quinhentos e trinta e três hectares). Cadastrada no INCRA sob n.º 304.111.222.333, área total 267,0ha.; "
                  "fração mínima de parcelamento 25,0ha.; n.º de módulos fiscais 2,96 e 304.111.222.444, área total 400,0ha., denominada Fazenda Riacho Doce, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 533.0, "denominacao": "Fazenda Riacho Doce"}},

    {"id": "area_construida_nao_confunde", "o_que": "Casa sede em m² e área do imóvel em ha",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Mangabeira, com uma casa sede de 180,00 m² e área de 62,1500 ha, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 62.15}},

    {"id": "area_corrigida_por_georreferenciamento", "o_que": "Abertura com área antiga e AV de georreferenciamento com a área nova",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Lajedo, com área de 300,0000 ha, no município de Serra Azul - BA.",
                  atos="AV-2/M-4.321 - GEORREFERENCIAMENTO - Em 12/05/2022, certificado pelo INCRA no SIGEF, o imóvel passa a ter a área de 287,4410 ha.\n"),
     "esperado": {"area_ha": 287.441}},

    {"id": "area_retificada", "o_que": "AV de retificação de área (sem georreferenciamento)",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Lajedo, com área de 300,0000 ha, no município de Serra Azul - BA.",
                  atos="AV-2/M-4.321 - RETIFICAÇÃO DE ÁREA - Em 12/05/2022, por sentença judicial, a área do imóvel fica retificada para 296,5000 ha.\n"),
     "esperado": {"area_ha": 296.5}},

    {"id": "area_ocr_letra_o", "o_que": "PDF escaneado: '25O,OOOO ha'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Boa Sorte, com área de 25O,OOOO ha, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 250.0}},

    # ------------------------------------------------------------------ nome e município
    {"id": "nome_sem_fazenda", "o_que": "Imóvel denominado só 'Lagoa Seca', sem a palavra Fazenda",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Uma gleba de terras rurais denominada \"Lagoa Seca\", com área de 50,0000 ha, no município de Serra Azul - BA."),
     "esperado": {"denominacao": "Lagoa Seca"}},

    {"id": "nome_com_apelido", "o_que": "Nome com 'também conhecida por'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Santa Clara, também conhecida por Fazenda Baixão, com área de 80,0000 ha, no município de Serra Azul - BA."),
     "esperado": {"denominacao": "Fazenda Santa Clara"}},

    {"id": "nome_em_caixa_alta", "o_que": "Nome todo em maiúsculas",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: FAZENDA SÃO JOÃO DO MATO, COM ÁREA DE 120,0000 HA, NO MUNICÍPIO DE SERRA AZUL - BA."),
     "esperado": {"denominacao": "Fazenda São João do Mato", "area_ha": 120.0, "municipio": "Serra Azul (BA)"}},

    {"id": "nome_alterado_por_averbacao", "o_que": "AV muda a denominação do imóvel",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Velha, com área de 80,0000 ha, no município de Serra Azul - BA.",
                  atos="AV-2/M-4.321 - ALTERAÇÃO DE DENOMINAÇÃO - Em 03/03/2020, a requerimento do proprietário, o imóvel passa a denominar-se Fazenda Nova Aurora.\n"),
     "esperado": {"denominacao": "Fazenda Nova Aurora"}},

    {"id": "municipio_neste_municipio", "o_que": "Abertura diz só 'neste município': vale o da comarca do cartório",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Barreiro, com área de 75,0000 ha, situada na zona rural deste município."),
     "esperado": {"municipio": "Serra Azul (BA)"}},

    {"id": "municipio_com_estado_por_extenso", "o_que": "'Município de Rio Verde, Estado da Bahia'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Riachão, com área de 75,0000 ha, situada no Município de Rio Verde, Estado da Bahia."),
     "esperado": {"municipio": "Rio Verde (BA)"}},

    {"id": "municipio_com_distrito", "o_que": "Distrito antes do município",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Sossego, com área de 75,0000 ha, situada no Distrito de Lagoinha, município de Serra Azul - BA."),
     "esperado": {"municipio": "Serra Azul (BA)"}},

    # ------------------------------------------------------------------ cabeçalho e cadastros
    {"id": "matricula_sem_ponto", "o_que": "Número da matrícula sem ponto e com 'Mat.'",
     "texto": mat("Mat. 5422 - Livro 2 - Ficha 01", "IMÓVEL: Fazenda Gameleira, com 30,0000 ha, no município de Serra Azul - BA.", m="5422"),
     "esperado": {"matricula": "5422", "livro_folha": "Livro 2 · ficha 01"}},

    {"id": "matricula_registro_anterior", "o_que": "Abertura cita a matrícula de origem; o número é o da certidão",
     "texto": mat("MATRÍCULA Nº 4.321 - LIVRO 2", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA. REGISTRO ANTERIOR: Matrícula nº 1.111 do Livro 2-B deste cartório."),
     "esperado": {"matricula": "4.321"}},

    {"id": "aberta_em_por_extenso", "o_que": "Data da abertura por extenso, depois de uma data do registro anterior",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA. Registro anterior: R-3 da matrícula 1.111, de 10/10/1970. Matrícula aberta em 25 de fevereiro de 1987."),
     "esperado": {"aberta_em": "25/02/1987"}},

    {"id": "ccir_atualizado_por_averbacao", "o_que": "CCIR da abertura trocado depois por AV: vale o mais novo",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA, cadastrada no INCRA sob o nº 950.123.456.789-0.",
                  atos="AV-2/M-4.321 - Em 01/02/2021, averba-se o novo CCIR do imóvel, código 950.999.888.777-6.\n"),
     "esperado": {"ccir": "950.999.888.777-6"}},

    {"id": "ccir_sem_pontos", "o_que": "Código do INCRA escrito sem pontos",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA. Código do imóvel no INCRA: 9501234567890."),
     "esperado": {"ccir": "950.123.456.789-0"}},

    {"id": "cpf_nao_vira_ccir", "o_que": "CPF do proprietário não pode ser lido como CCIR",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA. PROPRIETÁRIO: Maria Exemplo, CPF 123.456.789-09."),
     "esperado": {"ccir": ""}},

    {"id": "car_com_pontos", "o_que": "Número do CAR com pontos",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Cacimba, com 30,0000 ha, no município de Serra Azul - BA. CAR: BA-2930709-1A2B.3C4D.5E6F.7A8B.9C0D.1E2F.3A4B.5C6D."),
     "esperado": {"car": "BA-2930709-1A2B3C4D5E6F7A8B9C0D1E2F3A4B5C6D"}},

    # ------------------------------------------------------------------ confrontações
    {"id": "lados_com_pelo", "o_que": "'confrontando pelo norte com…, pelo nascente com…'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Oiti, com 60,0000 ha, no município de Serra Azul - BA, confrontando pelo norte com terras de Antônio Exemplo; pelo nascente com o Riacho Fundo; pelo sul com a Estrada Municipal; e pelo poente com a Fazenda Juazeiro."),
     "esperado": {"lados": {"norte": "Antônio Exemplo", "leste": "Riacho Fundo", "sul": "Estrada Municipal", "oeste": "Fazenda Juazeiro"}}},

    {"id": "lados_em_rotulos", "o_que": "Confrontações em rótulos: 'NORTE: …; SUL: …'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Oiti, com 60,0000 ha, no município de Serra Azul - BA. CONFRONTAÇÕES: NORTE: Fazenda Juazeiro; SUL: Rio Gavião; LESTE: Sítio Novo; OESTE: Estrada BA-262."),
     "esperado": {"lados": {"norte": "Fazenda Juazeiro", "sul": "Rio Gavião", "leste": "Sítio Novo", "oeste": "Estrada BA-262"}}},

    {"id": "lados_limita_se", "o_que": "'limitando-se ao norte com …'",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Oiti, com 60,0000 ha, no município de Serra Azul - BA, limitando-se ao norte com a Fazenda Juazeiro, ao sul com o Rio Gavião."),
     "esperado": {"lados": {"norte": "Fazenda Juazeiro", "sul": "Rio Gavião"}}},

    {"id": "georreferenciada_memorial", "o_que": "Memorial do SIGEF: vizinhos com matrícula, rio e estrada, metros somados",
     "texto": mat("MATRÍCULA: 4.321  FICHA: 01  CNM: 123456.2.0004321-77", "IMÓVEL: Fazenda Pedras Altas, com área de 51,2345 ha, no município de Serra Azul - BA.\n" + MEMORIAL +
                  "\nCERTIFICAÇÃO INCRA: 0a1b2c3d-1111-2222-3333-444455556666."),
     "esperado": {"georreferenciada": True, "vertices": 4, "cnm": "123456.2.0004321-77", "certificacao": "0a1b2c3d-1111-2222-3333-444455556666",
                  "confrontantes": ["FAZENDA PEDRA BRANCA", "Rio das Pedras", "SÍTIO CAPIM VERDE", "Estrada Vicinal"],
                  "confrontante_metros": {"FAZENDA PEDRA BRANCA": 800.0, "Rio das Pedras": 650.25}}},

    {"id": "georreferenciada_vizinho_com_matricula_depois", "o_que": "Vizinho escrito 'FAZENDA X (Mat. 3.001)'",
     "texto": mat("MATRÍCULA: 4.321", "IMÓVEL: Fazenda Pedras Altas, com área de 51,2345 ha, no município de Serra Azul - BA.\n"
                  "Inicia-se no vértice ABCD-M-0001; deste, segue confrontando com FAZENDA PEDRA BRANCA (Mat. 3.001), com azimute 90°00' e distância de 800,00 m até o vértice ABCD-M-0002; "
                  "deste, segue confrontando com Rio das Pedras, com azimute 180°00' e distância de 650,25 m até o vértice ABCD-P-0003; deste, segue até o vértice ABCD-M-0001."),
     "esperado": {"georreferenciada": True, "confrontantes": ["FAZENDA PEDRA BRANCA", "Rio das Pedras"], "confrontante_mat": {"FAZENDA PEDRA BRANCA": "3.001"}}},

    {"id": "certificacao_por_averbacao", "o_que": "Matrícula antiga georreferenciada depois por AV com o código do INCRA",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Lajedo, com área de 300,0000 ha, no município de Serra Azul - BA.",
                  atos="AV-2/M-4.321 - GEORREFERENCIAMENTO - Em 12/05/2022, certificação INCRA nº 9f8e7d6c-aaaa-bbbb-cccc-ddddeeeeffff, área de 298,0000 ha.\n"),
     "esperado": {"georreferenciada": True, "certificacao": "9f8e7d6c-aaaa-bbbb-cccc-ddddeeeeffff", "area_ha": 298.0}},

    # ------------------------------------------------------------------ formato do PDF
    {"id": "faixa_lateral_repetida", "o_que": "Faixa lateral do PDF assinado repetida em toda página",
     "texto": None, "paginas": [
         "Documento assinado digitalmente. Consulte em www.exemplo-cartorio.br código ABC123. Matrícula 9.999\n" + TOPO
         + "MATRÍCULA Nº 4.321 - LIVRO 2\nIMÓVEL: Fazenda Duas Barras, com área de 90,0000 ha, no município de Serra Azul - BA.",
         "Documento assinado digitalmente. Consulte em www.exemplo-cartorio.br código ABC123. Matrícula 9.999\n" + ATO.format(m="4.321")],
     "esperado": {"matricula": "4.321", "area_ha": 90.0, "denominacao": "Fazenda Duas Barras"}},

    {"id": "abertura_quebrada_entre_paginas", "o_que": "Abertura começa numa página e a área está na seguinte",
     "texto": None, "paginas": [
         TOPO + "MATRÍCULA Nº 4.321 - LIVRO 2\nIMÓVEL: Fazenda Duas Barras, situada no município de Serra Azul - BA, com a",
         "área de 90,0000 ha (noventa hectares)." + ATO.format(m="4.321")],
     "esperado": {"area_ha": 90.0, "denominacao": "Fazenda Duas Barras"}},

    {"id": "ocr_matricula_com_l", "o_que": "OCR lê 'MATRlCULA' e 'Nº' como 'N°'",
     "texto": mat("MATRlCULA N° 4.321", "IMÓVEL: Fazenda Cajueiro, com área de 40,0000 ha, no município de Serra Azul - BA."),
     "esperado": {"matricula": "4.321"}},

    # ------------------------------------------------------------------ casos que pedem a IA (as regras deixam o campo vazio)
    {"id": "area_so_por_extenso", "o_que": "Área escrita só por extenso, sem algarismos",
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Lagoa do Boi, com a área de cento e vinte hectares e cinquenta ares, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 120.5, "denominacao": "Fazenda Lagoa do Boi"}},

    {"id": "ia_nome_sem_palavra_chave", "o_que": "Nome do imóvel sem 'Fazenda' e sem aspas", "ia": True,
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: O imóvel rural conhecido como Boqueirão dos Anjos, com 70,0000 ha, no município de Serra Azul - BA."),
     "esperado": {"denominacao": "Boqueirão dos Anjos", "area_ha": 70.0}},

    {"id": "ia_municipio_em_frase_solta", "o_que": "Município citado no meio de uma frase, sem 'município de'", "ia": True,
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Jatobá, com 33,0000 ha, localizada às margens do Rio Gavião, na zona rural de Rio Verde, Bahia."),
     "esperado": {"municipio": "Rio Verde (BA)", "area_ha": 33.0}},

    {"id": "ia_nao_inventa_area", "o_que": "Abertura sem área nenhuma: a área fica vazia", "ia": True,
     "texto": mat("MATRÍCULA Nº 4.321", "IMÓVEL: Fazenda Jatobá, conforme descrição constante do título anterior, no município de Serra Azul - BA."),
     "esperado": {"area_ha": 0.0, "denominacao": "Fazenda Jatobá"}},
]
