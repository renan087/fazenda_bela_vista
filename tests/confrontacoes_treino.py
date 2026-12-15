"""Treino das confrontações de certidão georreferenciada (memorial descritivo com vértices, azimutes e distâncias):
situações fictícias em que o cartório escreve o memorial de jeitos diferentes, quebra linhas ou erra, com os vizinhos
que o SiSGeo tem de mostrar. Tudo inventado.

Cada caso: id, o que testa, as páginas e o esperado:
  vizinhos: lista na ordem, cada um {nome (trecho, sem diferenciar maiúsculas), mat, trechos, metros}
  georreferenciada, vertices, avisos_contem, avisos_sem.
"""

from __future__ import annotations

TOPO = "REGISTRO DE IMÓVEIS DE SERRA AZUL - BA\nCERTIDÃO DE INTEIRO TEOR\nMATRÍCULA: 4.321  FICHA: 01  CNM: 123456.2.0004321-77\n"
IMOVEL = "IMÓVEL: Fazenda Pedras Altas, zona rural do município de Serra Azul (BA), com área de 51,2345 ha.\n"
CERT = "\nCERTIFICAÇÃO INCRA: 0a1b2c3d-1111-2222-3333-444455556666.\n"
ATO = "R.01-4.321 – Serra Azul, 05/03/2026 – COMPRA E VENDA. TRANSMITENTES: [pessoa]. ADQUIRENTES: [pessoa].\n"


def geo(memorial: str, atos: str = "", abertura: str = IMOVEL, cert: str = CERT) -> str:
    return TOPO + abertura + memorial.strip() + cert + ATO + atos


def seg(v: int, conf: str, metros: str, az: str = "90°00'") -> str:
    return f"deste, segue confrontando com {conf}, com azimute {az} e distância de {metros} m até o vértice ABCD-M-{v:04d};\n"


INICIO = "Inicia-se a descrição deste perímetro no vértice ABCD-M-0001, de coordenadas Long: -41,100000, Lat: -14,900000;\n"
PB = "CNS: 01.234-5 | Mat. 3.001 | FAZENDA PEDRA BRANCA"
CV = "CNS: 01.234-5 | Mat. 3.150 | SÍTIO CAPIM VERDE"

CASOS: list[dict] = [
    {"id": "padrao_sigef", "o_que": "Memorial do SIGEF: vizinhos com CNS e matrícula, rio e estrada",
     "texto": geo(INICIO + seg(2, PB, "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(4, CV, "790,00") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"georreferenciada": True, "vertices": 4, "vizinhos": [
         {"nome": "Fazenda Pedra Branca", "mat": "3.001", "trechos": 1, "metros": 800.0}, {"nome": "Rio das Pedras", "mat": "", "metros": 650.25},
         {"nome": "Sítio Capim Verde", "mat": "3.150", "metros": 790.0}, {"nome": "Estrada Vicinal", "metros": 640.0}]}},

    {"id": "vizinho_em_varios_trechos", "o_que": "O mesmo vizinho em três trechos seguidos: um vizinho só, metros somados",
     "texto": geo(INICIO + seg(2, PB, "300,00") + seg(3, PB, "250,50", "120°00'") + seg(4, PB, "100,00", "150°00'") + seg(1, "Rio das Pedras", "700,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "trechos": 3, "metros": 650.5}, {"nome": "Rio das Pedras", "trechos": 1}]}},

    {"id": "mesmo_vizinho_maiusculas_e_acento", "o_que": "Sem matrícula, o mesmo nome escrito com e sem maiúsculas e acento",
     "texto": geo(INICIO + seg(2, "FAZENDA JATOBÁ", "300,00") + seg(3, "Rio das Pedras", "400,00") + seg(4, "Fazenda Jatoba", "200,00") + seg(1, "Estrada Vicinal", "500,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Jatobá", "trechos": 2, "metros": 500.0}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "mesma_matricula_nome_abreviado", "o_que": "Mesma matrícula com o nome abreviado num trecho: fica um vizinho, com o nome completo",
     "texto": geo(INICIO + seg(2, PB, "300,00") + seg(3, "CNS: 01.234-5 | Mat. 3.001 | FAZ. PEDRA BRANCA", "200,00") + seg(1, "Rio das Pedras", "400,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001", "trechos": 2, "metros": 500.0}, {"nome": "Rio das Pedras"}]}},

    {"id": "distancia_antes_do_vizinho", "o_que": "Azimute e distância vêm antes do 'confrontando com'",
     "texto": geo(INICIO + "deste, segue com azimute 90°00' e distância de 812,40 m, confrontando com " + PB + ", até o vértice ABCD-M-0002;\n"
                  "deste, segue com azimute 180°00' e distância de 433,10 m, confrontando com Rio das Pedras, até o vértice ABCD-M-0003;\n"
                  "deste, segue com azimute 270°00' e distância de 500,00 m, confrontando com Estrada Vicinal, até o vértice ABCD-M-0001."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "metros": 812.4}, {"nome": "Rio das Pedras", "metros": 433.1}, {"nome": "Estrada Vicinal", "metros": 500.0}]}},

    {"id": "distancia_em_metros_por_extenso", "o_que": "'distância de 812,40 metros'",
     "texto": geo(INICIO + "deste, segue confrontando com " + PB + ", com azimute 90°00' e distância de 812,40 metros até o vértice ABCD-M-0002;\n"
                  "deste, segue confrontando com Rio das Pedras, com azimute 180°00' e distância de 433,10 metros até o vértice ABCD-M-0003;\n"
                  "deste, segue confrontando com Estrada Vicinal, com azimute 270°00' e distância de 500,00 metros até o vértice ABCD-M-0001."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "metros": 812.4}, {"nome": "Rio das Pedras", "metros": 433.1}, {"nome": "Estrada Vicinal", "metros": 500.0}]}},

    {"id": "distancia_abreviada", "o_que": "Memorial em formato curto: 'Az: 90°00'00\" Dist: 812,40m'",
     "texto": geo(INICIO + "Do vértice ABCD-M-0001 ao ABCD-M-0002: Az: 90°00'00\" Dist: 812,40m, confrontando com " + PB + ";\n"
                  "Do vértice ABCD-M-0002 ao ABCD-M-0003: Az: 180°00'00\" Dist: 433,10m, confrontando com Rio das Pedras;\n"
                  "Do vértice ABCD-M-0003 ao ABCD-M-0001: Az: 270°00'00\" Dist: 500,00m, confrontando com Estrada Vicinal."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "metros": 812.4}, {"nome": "Rio das Pedras", "metros": 433.1}, {"nome": "Estrada Vicinal", "metros": 500.0}]}},

    {"id": "nome_do_imovel_e_proprietario", "o_que": "'FAZENDA X / PEDRO EXEMPLO': fica o nome do imóvel vizinho",
     "texto": geo(INICIO + seg(2, "CNS: 01.234-5 | Mat. 3.001 | FAZENDA PEDRA BRANCA / PEDRO EXEMPLO SOUZA", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "vizinho_pessoa_com_cpf", "o_que": "Vizinho é uma pessoa com CPF: o CPF não entra no nome",
     "texto": geo(INICIO + seg(2, "JOÃO EXEMPLO FILHO, CPF 123.456.789-09", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "João Exemplo Filho", "mat": ""}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "posse_sem_matricula", "o_que": "Vizinho é uma posse, sem matrícula",
     "texto": geo(INICIO + seg(2, "posse de Maria Exemplo", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "terras devolutas do Estado", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Posse de Maria Exemplo", "mat": ""}, {"nome": "Rio das Pedras"}, {"nome": "Terras devolutas do Estado"}]}},

    {"id": "margem_do_rio_sem_confrontando", "o_que": "Trecho pelo rio sem a palavra 'confrontando': 'segue pela margem direita do Rio X'",
     "texto": geo(INICIO + seg(2, PB, "800,00") + "deste, segue pela margem direita do Rio Gavião, a jusante, com distância de 1.020,30 m até o vértice ABCD-P-0003;\n"
                  + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca"}, {"nome": "Rio Gavião", "metros": 1020.3}, {"nome": "Estrada Vicinal"}]}},

    {"id": "faixa_de_dominio_da_rodovia", "o_que": "'confrontando com a faixa de domínio da Rodovia BA-262'",
     "texto": geo(INICIO + seg(2, PB, "800,00") + seg(3, "a faixa de domínio da Rodovia BA-262", "650,25") + seg(1, "Rio das Pedras", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca"}, {"nome": "Rodovia BA-262", "metros": 650.25}, {"nome": "Rio das Pedras"}]}},

    {"id": "linha_quebrada_no_meio", "o_que": "PDF quebra a linha no meio da matrícula e do nome do vizinho",
     "texto": geo(INICIO + "deste, segue confrontando com CNS: 01.234-5 | Mat.\n3.001 | FAZENDA PEDRA\nBRANCA, com azimute 90°00' e distância de 800,00 m até o vértice ABCD-M-0002;\n"
                  "deste, segue confrontando com Rio das\nPedras, com azimute 180°00' e distância de 650,25 m até o vértice ABCD-P-0003;\n" + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001", "metros": 800.0}, {"nome": "Rio das Pedras", "metros": 650.25}, {"nome": "Estrada Vicinal"}]}},

    {"id": "memorial_em_duas_paginas", "o_que": "Memorial continua na página seguinte, com a faixa lateral repetida",
     "texto": None, "paginas": [
         "Assinado digitalmente por Oficial Exemplo – consulte a autenticidade em exemplo-cartorio.br/abc123\n" + TOPO + IMOVEL + INICIO + seg(2, PB, "800,00")
         + "deste, segue confrontando com Rio das Pedras, com azimute 180°00' e distância",
         "Assinado digitalmente por Oficial Exemplo – consulte a autenticidade em exemplo-cartorio.br/abc123\nde 650,25 m até o vértice ABCD-P-0003;\n"
         + seg(1, "Estrada Vicinal", "640,00") + CERT + ATO],
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "metros": 800.0}, {"nome": "Rio das Pedras", "metros": 650.25}, {"nome": "Estrada Vicinal"}]}},

    {"id": "matricula_sem_ponto", "o_que": "'Mat 3001' sem ponto: mostra 3.001",
     "texto": geo(INICIO + seg(2, "CNS: 01.234-5 | Mat 3001 | FAZENDA PEDRA BRANCA", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "vizinho_por_extenso_com_matricula", "o_que": "'o imóvel da matrícula nº 3.001 deste cartório, denominado Fazenda Pedra Branca'",
     "texto": geo(INICIO + seg(2, "o imóvel objeto da matrícula nº 3.001 deste Registro, denominado Fazenda Pedra Branca", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "cns_sem_barras", "o_que": "'CNS 01.234-5, Matrícula 3.001, FAZENDA PEDRA BRANCA' com vírgulas",
     "texto": geo(INICIO + seg(2, "CNS 01.234-5, Matrícula 3.001, FAZENDA PEDRA BRANCA", "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "outro_verbo_confrontante", "o_que": "'confrontante: Fazenda Juá' e 'divisando com Sítio Novo'",
     "texto": geo(INICIO + "deste, segue com azimute 90°00' e distância de 800,00 m até o vértice ABCD-M-0002, confrontante: Fazenda Juá;\n"
                  "deste, segue com azimute 180°00' e distância de 650,25 m até o vértice ABCD-M-0003, divisando com Sítio Novo;\n"
                  "deste, segue com azimute 270°00' e distância de 640,00 m até o vértice ABCD-M-0001, confrontante: Estrada Vicinal."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Juá", "metros": 800.0}, {"nome": "Sítio Novo", "metros": 650.25}, {"nome": "Estrada Vicinal", "metros": 640.0}]}},

    {"id": "georreferenciamento_antigo_sem_sigef", "o_que": "Memorial com vértices M-01, P-02 (antes do SIGEF), sem certificação",
     "texto": geo("Inicia-se no vértice M-01, de coordenadas UTM E=500.000,00 e N=8.350.000,00; deste, segue confrontando com Fazenda Juá, com azimute 90°00' e distância de 800,00 m até o vértice M-02; "
                  "deste, segue confrontando com Rio das Pedras, com azimute 180°00' e distância de 650,25 m até o vértice P-03; "
                  "deste, segue confrontando com Estrada Vicinal, com azimute 270°00' e distância de 640,00 m até o vértice M-01.", cert=""),
     "esperado": {"georreferenciada": True, "vertices": 3, "vizinhos": [{"nome": "Fazenda Juá"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "memorial_na_averbacao", "o_que": "Matrícula antiga georreferenciada por AV: os vizinhos vêm do memorial da AV",
     "texto": geo("", cert="", abertura="IMÓVEL: Fazenda Pedras Altas, com área de 52,0000 ha, no município de Serra Azul - BA, confrontando ao norte com Fazenda Velha; ao sul com Rio das Pedras.\n",
                  atos="AV.02-4.321 – GEORREFERENCIAMENTO – Em 10/10/2023, certificação INCRA 9f8e7d6c-aaaa-bbbb-cccc-ddddeeeeffff, área de 51,2345 ha. " + INICIO
                  + seg(2, PB, "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00")),
     "esperado": {"georreferenciada": True, "vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "perimetro_confere", "o_que": "Perímetro declarado bate com a soma dos trechos: sem aviso",
     "texto": geo(INICIO + seg(2, PB, "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00") + "Perímetro: 2.090,25 m."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}, "avisos_sem": ["perímetro"]},

    {"id": "perimetro_nao_confere", "o_que": "Perímetro declarado diferente da soma dos trechos: aviso para conferir",
     "texto": geo(INICIO + seg(2, PB, "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00") + "Perímetro: 2.790,25 m."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca"}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}, "avisos_contem": ["perímetro"]},

    {"id": "trecho_sem_vizinho_continua", "o_que": "Trecho sem 'confrontando' continua o vizinho anterior",
     "texto": geo(INICIO + seg(2, PB, "300,00") + "deste, segue com azimute 100°00' e distância de 200,00 m até o vértice ABCD-M-0003;\n" + seg(1, "Rio das Pedras", "640,00")),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "trechos": 2, "metros": 500.0}, {"nome": "Rio das Pedras", "metros": 640.0}]}},

    {"id": "muitos_vizinhos", "o_que": "Imóvel com 15 vizinhos: todos aparecem",
     "texto": geo(INICIO + "".join(seg(i + 2, f"CNS: 01.234-5 | Mat. {3001 + i} | SÍTIO NÚMERO {i + 1}", "100,00") for i in range(15))),
     "esperado": {"n_vizinhos": 15}},

    {"id": "tudo_em_maiusculas", "o_que": "Memorial todo em maiúsculas",
     "texto": geo(INICIO.upper() + seg(2, PB, "800,00").upper() + seg(3, "RIO DAS PEDRAS", "650,25").upper() + seg(1, "ESTRADA VICINAL", "640,00").upper()),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001", "metros": 800.0}, {"nome": "Rio das Pedras", "metros": 650.25}, {"nome": "Estrada Vicinal"}]}},

    {"id": "vizinho_da_abertura_nao_entra_no_memorial", "o_que": "Abertura georreferenciada que também cita 'ao norte com…' antes do memorial: valem os vizinhos do memorial",
     "texto": geo(INICIO + seg(2, PB, "800,00") + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00"),
                  abertura="IMÓVEL: Fazenda Pedras Altas, com área de 51,2345 ha, no município de Serra Azul - BA, que confronta ao norte com Fazenda Pedra Branca, conforme memorial abaixo:\n"),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "trechos": 1, "metros": 800.0}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}},

    {"id": "memorial_em_tabela", "o_que": "Memorial em tabela: De, Para, Azimute, Distância e Confrontante por linha",
     "texto": geo("DE  PARA  AZIMUTE  DISTÂNCIA (m)  CONFRONTANTE\n"
                  "ABCD-M-0001  ABCD-M-0002  90°00'  800,00  FAZENDA PEDRA BRANCA – Mat. 3.001\n"
                  "ABCD-M-0002  ABCD-P-0003  180°00'  650,25  RIO DAS PEDRAS\n"
                  "ABCD-P-0003  ABCD-M-0004  200°00'  120,00  RIO DAS PEDRAS\n"
                  "ABCD-M-0004  ABCD-M-0001  270°00'  640,00  ESTRADA VICINAL\n"),
     "esperado": {"vertices": 4, "vizinhos": [{"nome": "Fazenda Pedra Branca", "mat": "3.001", "metros": 800.0}, {"nome": "Rio das Pedras", "trechos": 2, "metros": 770.25},
                                              {"nome": "Estrada Vicinal", "metros": 640.0}]}},

    {"id": "coordenadas_utm_com_virgula", "o_que": "Coordenadas UTM com vírgula e 'E=' 'N=' no meio do trecho não viram distância",
     "texto": geo(INICIO + "deste, segue confrontando com " + PB + ", com azimute 90°00' e distância de 800,00 m até o vértice ABCD-M-0002, de coordenadas E=500.800,00 m e N=8.350.000,00 m;\n"
                  + seg(3, "Rio das Pedras", "650,25") + seg(1, "Estrada Vicinal", "640,00") + "Perímetro: 2.090,25 m."),
     "esperado": {"vizinhos": [{"nome": "Fazenda Pedra Branca", "metros": 800.0}, {"nome": "Rio das Pedras"}, {"nome": "Estrada Vicinal"}]}, "avisos_sem": ["perímetro"]},
]
