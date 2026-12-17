"""Treino do leitor de certidão: situações fictícias em que o cartório escreve diferente, erra ou deixa a leitura
difícil, cada uma com o que o SiSGeo tem de mostrar. Nomes, números e bancos são inventados.

Cada caso: id, o que testa, as páginas e o esperado por ato (só os campos que importam no caso):
  situacao (vigor | vencida | baixada), baixa (começo, ex. "AV-4"), tipo, vencimento, credor, cedula (trecho), valor,
  e ainda avisos_contem / avisos_sem (trechos de aviso), fecho_ok (True/False), sem (atos que não podem virar ônus).
Os casos com "ia": True dependem do Haiku para ficar completos; as regras sozinhas deixam o campo vazio.
"""

from __future__ import annotations

HOJE = (2026, 12, 15)


def cert(corpo: str, mat: str = "7.777", fecho: str = "") -> str:
    return (f"REGISTRO DE IMÓVEIS DE SERRA AZUL - BA\nCERTIDÃO DE INTEIRO TEOR da Matrícula n.º {mat}, cujo teor é o seguinte: "
            f"Imóvel rural denominado Fazenda Boa Esperança, com a área de 250,0000ha, no município de Serra Azul-BA.\n"
            f"{corpo.strip()}\n{fecho}")


COMPRA = "R-1/M-7.777 - COMPRA E VENDA - Em 10/03/1995, por escritura pública, o imóvel foi transferido para João Exemplo. Valor R$ 100.000,00.\n"

CASOS: list[dict] = [
    # ------------------------------------------------------------------ baixas
    {"id": "baixa_cita_registro_errado", "o_que": "Baixa cita o R-3, mas a cédula dela é a do R-2",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária n.º 21/0001-5, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 50.000,00, vencimento em 30/06/2012.
R-3/M-7.777 - Cédula Rural Hipotecária n.º 21/0009-7, hipoteca cedular de 2º grau ao Banco do Brasil S.A., valor R$ 80.000,00, vencimento em 30/06/2031.
AV-4/M-7.777 - BAIXA - Autorizamos a baixa da hipoteca registrada sob R-3/M-7.777, Cédula Rural Hipotecária n.º 21/0001-5, por quitação. Em 05/08/2013."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-4"}, "R-3": {"situacao": "vigor"}},
     "avisos_contem": ["AV-4 cita o R-3, mas a cédula é do R-2"]},

    {"id": "baixa_so_pela_cedula", "o_que": "Baixa não cita registro nenhum, só a cédula",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Pignoratícia e Hipotecária nº 40/1234-X, hipoteca cedular de 1º grau ao Banco do Nordeste do Brasil S/A, valor R$ 120.000,00, vencimento em 15/04/2020.
AV-3/M-7.777 - AVERBAÇÃO DE BAIXA DE GARANTIA - Instrumento particular de quitação do Banco do Nordeste referente à Cédula Rural Pignoratícia e Hipotecária nº 40/1234-X. Em 02/05/2020."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-3"}}, "avisos_sem": ["não casou"]},

    {"id": "baixa_cedula_escrita_diferente", "o_que": "Na baixa o número da cédula vem com espaço e sem o traço",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº FIR-96/109-8, hipoteca cedular ao Banco do Nordeste do Brasil S/A, valor R$ 190.000,00, vencimento em 31/10/2003.
AV-3/M-7.777 - Instrumento particular de quitação, comprobatório da liquidação do débito referente à Cédula Rural Hipotecária nº FIR 96/1098. Em 04/11/2015."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-3"}}, "avisos_sem": ["não casou"]},

    {"id": "baixa_de_varios_numa_so", "o_que": "Uma averbação cancela três hipotecas de uma vez",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 10/0001-1, valor R$ 10.000,00, vencimento em 01/01/2010.
R-3/M-7.777 - Hipoteca cedular de 2º grau ao Banco do Brasil S.A., Cédula nº 10/0002-2, valor R$ 20.000,00, vencimento em 01/01/2011.
R-4/M-7.777 - Hipoteca cedular de 3º grau ao Banco do Brasil S.A., Cédula nº 10/0003-3, valor R$ 30.000,00, vencimento em 01/01/2012.
AV-5/M-7.777 - CANCELAMENTO - Ficam canceladas as hipotecas registradas sob R-2, R-3 e R-4 desta matrícula, por autorização do credor. Em 10/02/2013."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-5"}, "R-3": {"situacao": "baixada", "baixa": "AV-5"}, "R-4": {"situacao": "baixada", "baixa": "AV-5"}}},

    {"id": "baixa_cita_registro_de_outra_matricula", "o_que": "A baixa cita o R-11 da matrícula de origem, que não é o R-11 desta",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 88/0500-1, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor Cz$ 900.000,00, vencimento em 31/07/1989.
R-11/M-7.777 - Cédula Rural Hipotecária nº 22/0777-0, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 300.000,00, vencimento em 15/12/2030.
AV-12/M-7.777 - Autorizamos a baixa do registro de instrumento de crédito: Reg. R-11/M1.770, fls. 288, livro 2-M; R-2/M7.777. Em 02/09/1991."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-12"}, "R-11": {"situacao": "vigor"}}},

    {"id": "baixa_pelo_valor_e_banco", "o_que": "Quitação sem registro e sem cédula: só o banco e o valor",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca de 1º grau em favor do Banco Bradesco S.A., Cédula de Crédito Bancário nº 555.111, valor R$ 75.500,00, vencimento em 10/10/2019.
R-3/M-7.777 - Hipoteca de 2º grau em favor do Banco do Brasil S.A., Cédula nº 777.222, valor R$ 40.000,00, vencimento em 10/10/2032.
AV-4/M-7.777 - QUITAÇÃO - Termo de quitação e liberação de garantia emitido pelo Banco Bradesco S.A., referente à hipoteca no valor de R$ 75.500,00. Em 20/11/2019."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-4"}, "R-3": {"situacao": "vigor"}}},

    {"id": "liberacao_parcial_nao_e_baixa", "o_que": "Liberação parcial de área: a hipoteca continua",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula Rural Hipotecária nº 30/0303-3, valor R$ 400.000,00, vencimento em 15/08/2030.
AV-3/M-7.777 - LIBERAÇÃO PARCIAL DE HIPOTECA - O credor libera da hipoteca do R-2 a área de 20,0000ha desmembrada, permanecendo a garantia sobre o remanescente. Em 01/03/2024."""),
     "esperado": {"R-2": {"situacao": "vigor", "baixa": ""}}, "avisos_contem": ["AV-3 libera só parte"]},

    {"id": "aditivo_que_libera_penhor_nao_baixa_hipoteca", "o_que": "Aditivo que libera o penhor e mantém a hipoteca",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Pignoratícia e Hipotecária nº 50/5050-5, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 600.000,00, vencimento em 15/08/2027.
AV-3/M-7.777 - ADITIVO DE RE-RATIFICAÇÃO à Cédula Rural Pignoratícia e Hipotecária nº 50/5050-5, registrada sob R-2, ficando liberada a garantia de penhor das máquinas e mantida a hipoteca, prorrogando o vencimento final para 15/08/2031. Em 10/09/2025."""),
     "esperado": {"R-2": {"situacao": "vigor", "baixa": "", "vencimento": "15/08/2031"}}},

    {"id": "cancelamento_de_penhora_por_mandado", "o_que": "Penhora cancelada por mandado judicial",
     "texto": cert(COMPRA + """R-2/M-7.777 - PENHORA - Por mandado da Vara do Trabalho de Serra Azul, processo nº 0000123-45.2018.5.05.0001, foi penhorado o imóvel para garantia da dívida de R$ 80.000,00. Em 12/04/2019.
AV-3/M-7.777 - CANCELAMENTO DE PENHORA - Por mandado judicial expedido nos autos do processo nº 0000123-45.2018.5.05.0001, fica cancelada a penhora registrada sob R-2. Em 05/06/2022."""),
     "esperado": {"R-2": {"tipo": "Penhora judicial", "situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "indisponibilidade_averbada_e_cancelada", "o_que": "Indisponibilidade é averbação (AV), e o cancelamento cita o AV",
     "texto": cert(COMPRA + """AV-2/M-7.777 - INDISPONIBILIDADE DE BENS - Protocolo CNIB nº 202301.1010.0001, determinada nos autos do processo nº 0800000-00.2022.8.05.0001. Em 10/01/2023.
AV-3/M-7.777 - CANCELAMENTO DE INDISPONIBILIDADE - Protocolo CNIB nº 202306.2020.0002, fica cancelada a indisponibilidade averbada sob AV-2 desta matrícula. Em 20/06/2023."""),
     "esperado": {"AV-2": {"tipo": "Indisponibilidade", "situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "alienacao_fiduciaria_cancelada", "o_que": "Alienação fiduciária ao banco de máquinas e o cancelamento",
     "texto": cert(COMPRA + """R-2/M-7.777 - ALIENAÇÃO FIDUCIÁRIA - Por Cédula de Crédito Bancário nº 9988776, o proprietário alienou fiduciariamente o imóvel ao Banco John Deere S.A., valor da dívida R$ 1.250.000,00, vencimento final em 15/03/2029.
AV-3/M-7.777 - CANCELAMENTO DA PROPRIEDADE FIDUCIÁRIA - Termo de quitação do Banco John Deere S.A. referente à Cédula de Crédito Bancário nº 9988776, registrada sob R-2. Em 18/03/2026."""),
     "esperado": {"R-2": {"tipo": "Alienação fiduciária", "credor": "Banco John Deere", "situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "usufruto_extinto_por_falecimento", "o_que": "Usufruto extinto pela morte da usufrutuária",
     "texto": cert(COMPRA + """R-2/M-7.777 - DOAÇÃO COM RESERVA DE USUFRUTO - Maria Exemplo doou o imóvel aos filhos, reservando para si o usufruto vitalício. Em 10/05/2005.
AV-3/M-7.777 - EXTINÇÃO DE USUFRUTO - Averba-se a extinção do usufruto registrado sob R-2, pelo falecimento da usufrutuária, conforme certidão de óbito. Em 14/02/2021."""),
     "esperado": {"R-2": {"tipo": "Usufruto", "situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "baixa_cita_registro_por_extenso", "o_que": "Baixa diz 'registrada sob o nº 5' em vez de R-5",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Sicredi, Cédula Rural Hipotecária nº B60430011-7, valor R$ 220.000,00, vencimento em 01/05/2027.
R-3/M-7.777 - Hipoteca cedular de 2º grau ao Sicredi, Cédula Rural Hipotecária nº B60430019-2, valor R$ 90.000,00, vencimento em 01/05/2028.
AV-4/M-7.777 - BAIXA DE HIPOTECA - Fica cancelada a hipoteca registrada sob o nº 3 desta matrícula, por quitação. Em 03/06/2025."""),
     "esperado": {"R-2": {"situacao": "vigor"}, "R-3": {"situacao": "baixada", "baixa": "AV-4"}}},

    {"id": "baixa_com_ponto_no_numero_do_registro", "o_que": "Baixa cita 'R.2' e 'R 3' (com ponto e com espaço)",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca de 1º grau ao Banco do Brasil S.A., valor R$ 15.000,00, vencimento em 01/01/2001.
R-3/M-7.777 - Hipoteca de 2º grau ao Banco do Brasil S.A., valor R$ 25.000,00, vencimento em 01/01/2002.
AV-4/M-7.777 - Ficam canceladas as hipotecas dos registros R.2 e R 3, por quitação. Em 05/05/2005."""),
     "esperado": {"R-2": {"situacao": "baixada"}, "R-3": {"situacao": "baixada"}}},

    # ------------------------------------------------------------------ vencimento e datas
    {"id": "vencimento_por_extenso", "o_que": "Vencimento escrito por extenso",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 33/3333-3, emitida em 10/01/2024, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 70.000,00, com vencimento em quinze de março de dois mil e trinta."""),
     "esperado": {"R-2": {"vencimento": "15/03/2030", "situacao": "vigor"}}},

    {"id": "vencimento_na_ultima_parcela", "o_que": "Parcelas: vale a última, não a primeira",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 44/4444-4, emitida em 05/05/2023, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 500.000,00, pagável em 5 parcelas anuais, vencendo-se a primeira em 15/06/2024 e a última em 15/06/2028."""),
     "esperado": {"R-2": {"vencimento": "15/06/2028", "situacao": "vigor"}}},

    {"id": "aditivo_prorroga", "o_que": "Aditivo prorroga e a hipoteca volta a estar em vigor",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 55/5555-5, emitida em 10/10/2019, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 260.000,00, vencimento em 10/10/2024.
AV-3/M-7.777 - ADITIVO DE PRORROGAÇÃO à Cédula Rural Hipotecária nº 55/5555-5, prorrogando o vencimento de 10/10/2024 para 10/10/2031. Em 01/10/2024."""),
     "esperado": {"R-2": {"vencimento": "10/10/2031", "situacao": "vigor"}}},

    {"id": "vencimento_com_ano_errado", "o_que": "Cartório digitou o vencimento antes da emissão",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 66/6666-6, emitida em 20/05/2022, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 330.000,00, vencimento em 20/05/2002."""),
     "esperado": {"R-2": {"vencimento": ""}}, "avisos_contem": ["R-2"]},

    {"id": "vencimento_com_ordinal_e_pontos", "o_que": "Datas '1º/12/2027' e '30.11.2029'",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 77/7777-7, emitida em 02/02/2022, valor R$ 45.000,00, vencimento em 1º/12/2027.
R-3/M-7.777 - Hipoteca cedular de 2º grau ao Banco do Brasil S.A., Cédula nº 77/7778-8, emitida em 03/03/2023, valor R$ 55.000,00, vencimento: 30.11.2029."""),
     "esperado": {"R-2": {"vencimento": "01/12/2027"}, "R-3": {"vencimento": "30/11/2029"}}},

    {"id": "prestacao_unica", "o_que": "Uma prestação só, com data por extenso do mês",
     "texto": cert(COMPRA + """R-2/M-7.777 - Escritura de composição e confissão de dívida garantida em hipoteca de 1º grau ao Banco do Nordeste do Brasil S/A, dívida de R$ 1.464.000,00, em uma única prestação com vencimento fixado para 1º de dezembro de 2030."""),
     "esperado": {"R-2": {"vencimento": "01/12/2030", "situacao": "vigor", "data": ""}}},

    {"id": "vencida_sem_baixa", "o_que": "Venceu e não tem baixa: continua gravando",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cédula Rural Hipotecária nº 88/8888-8, emitida em 01/02/2018, hipoteca cedular de 1º grau ao Banco do Brasil S.A., valor R$ 99.000,00, vencimento em 01/02/2021."""),
     "esperado": {"R-2": {"situacao": "vencida", "baixa": ""}}},

    # ------------------------------------------------------------------ tipo, grau, credor, valor
    {"id": "grau_por_extenso", "o_que": "Grau escrito por extenso e com sinal de grau",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de segundo grau ao Banco do Brasil S.A., Cédula nº 12/1212-1, valor R$ 10.000,00, vencimento em 01/01/2030.
R-3/M-7.777 - Hipoteca cedular de terceiro grau ao Banco do Brasil S.A., Cédula nº 12/1213-2, valor R$ 20.000,00, vencimento em 01/01/2031.
R-4/M-7.777 - Hipoteca cedular de 4° grau ao Banco do Brasil S.A., Cédula nº 12/1214-3, valor R$ 30.000,00, vencimento em 01/01/2032.
R-5/M-7.777 - Hipoteca cedular de 7.º (sétimo) grau ao Banco do Brasil S.A., Cédula nº 12/1215-4, valor R$ 40.000,00, vencimento em 01/01/2033."""),
     "esperado": {"R-2": {"tipo": "Hipoteca cedular de 2º grau"}, "R-3": {"tipo": "Hipoteca cedular de 3º grau"},
                  "R-4": {"tipo": "Hipoteca cedular de 4º grau"}, "R-5": {"tipo": "Hipoteca cedular de 7º grau"}}},

    {"id": "grau_da_hipoteca_e_nao_do_penhor", "o_que": "Penhor de 1º grau no mesmo ato não muda o grau da hipoteca",
     "texto": cert(COMPRA + """R-2/M-7.777 - Garantia: penhor cedular de primeiro grau da safra de café 2026/2027 e hipoteca cedular de segundo grau do imóvel ao Banco do Brasil S.A., Cédula Rural Pignoratícia e Hipotecária nº 40/0202-2, valor R$ 380.000,00, vencimento em 15/07/2029."""),
     "esperado": {"R-2": {"tipo": "Hipoteca cedular de 2º grau"}}},

    {"id": "cooperativa_de_credito", "o_que": "Credor é cooperativa com nome longo",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau em favor da COOPERATIVA DE CRÉDITO DE LIVRE ADMISSÃO DO SERTÃO - SICOOB SERTÃO, Cédula Rural Hipotecária nº 1.234.567, valor R$ 150.000,00, vencimento em 30/09/2030."""),
     "esperado": {"R-2": {"credor": "Sicoob", "cedula": "1.234.567"}}},

    {"id": "cedula_de_produto_rural", "o_que": "CPR com hipoteca",
     "texto": cert(COMPRA + """R-2/M-7.777 - CÉDULA DE PRODUTO RURAL nº CPR-2025/0042, emitida em 01/08/2025, com garantia de hipoteca cedular de 1º grau a Cresol, valor R$ 210.000,00, vencimento em 30/06/2027."""),
     "esperado": {"R-2": {"tipo": "Hipoteca cedular de 1º grau", "credor": "Cresol", "cedula": "CPR-2025/0042", "vencimento": "30/06/2027"}}},

    {"id": "moeda_antiga", "o_que": "Valor em cruzado novo",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 89/0001-0, valor NCz$ 12.500,00, vencimento em 30/06/1990."""),
     "esperado": {"R-2": {"valor": "NCz$ 12.500,00"}}},

    {"id": "penhor_de_safra", "o_que": "Só penhor de safra (não grava a terra)",
     "texto": cert(COMPRA + """R-2/M-7.777 - PENHOR CEDULAR de 1º grau da safra de café 2027 ao Banco do Brasil S.A., Cédula Rural Pignoratícia nº 41/4141-4, valor R$ 90.000,00, vencimento em 30/09/2027."""),
     "esperado": {"R-2": {"tipo": "Penhor de safra"}}},

    {"id": "arrendamento_nao_e_hipoteca", "o_que": "Arrendamento registrado no 'Cartório de Imóveis e Hipotecas'",
     "texto": cert(COMPRA + """R-2/M-7.777 - Cartório de Registro de Imóveis e Hipotecas. Contrato de arrendamento rural de 120,0ha, datado de 01/07/2020, prazo de 10 anos, término em 30/06/2030."""),
     "esperado": {"R-2": {"tipo": "Arrendamento"}}},

    {"id": "construcao_e_reserva_nao_sao_onus", "o_que": "Averbações comuns não viram ônus",
     "texto": cert(COMPRA + """AV-2/M-7.777 - CONSTRUÇÃO - Averba-se a construção de uma casa sede com 120,00m². Em 01/01/2015.
AV-3/M-7.777 - RESERVA LEGAL - Termo de averbação de reserva legal de 50,0ha, gravada como de preservação. Em 10/10/2010.
AV-4/M-7.777 - CCIR - Averba-se o CCIR nº 950.123.456.789-0. Em 03/03/2016."""),
     "esperado": {}, "sem": ["AV-2", "AV-3", "AV-4"]},

    # ------------------------------------------------------------------ formato
    {"id": "atos_com_ponto_e_zero", "o_que": "Atos escritos 'R.02-7.777' e 'AV.03-7.777'",
     "texto": cert(COMPRA.replace("R-1/M-7.777", "R.01-7.777") + """R.02-7.777 - HIPOTECA cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 60/0606-6, valor R$ 60.000,00, vencimento em 06/06/2016.
AV.03-7.777 - BAIXA - Cancela-se a hipoteca do R.02-7.777, cédula nº 60/0606-6, por quitação. Em 07/07/2016."""),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "atos_em_caixa_alta_com_m", "o_que": "Atos 'R-3 - M-7777 - HIPOTECA'",
     "texto": cert(COMPRA + """R-2 - M-7777 - HIPOTECA CEDULAR DE 1º GRAU ao BANCO DO BRASIL S.A., CÉDULA RURAL HIPOTECÁRIA Nº 70/7070-7, VALOR R$ 70.000,00, VENCIMENTO EM 07/07/2030.
AV-3 - M-7777 - CANCELAMENTO DA HIPOTECA DO R-2, CÉDULA Nº 70/7070-7, POR QUITAÇÃO. EM 08/08/2025.""", mat="7777"),
     "esperado": {"R-2": {"situacao": "baixada", "baixa": "AV-3"}}},

    {"id": "fecho_diz_nada_mas_tem_onus", "o_que": "O fecho diz que não há ônus, mas há hipoteca sem baixa",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 80/0808-8, valor R$ 80.000,00, vencimento em 08/08/2030.""",
                   fecho="CERTIFICO ainda que sobre o imóvel não há ônus reais nem ações reipersecutórias. O referido é verdade e dou fé."),
     "esperado": {"R-2": {"situacao": "vigor"}}, "fecho_ok": False},

    {"id": "fecho_cita_os_onus", "o_que": "O fecho cita os ônus que continuam e bate com a lista",
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula nº 81/0101-1, valor R$ 10.000,00, vencimento em 01/01/2030.
R-3/M-7.777 - Hipoteca cedular de 2º grau ao Banco do Brasil S.A., Cédula nº 81/0102-2, valor R$ 20.000,00, vencimento em 01/01/2031.""",
                   fecho="CERTIFICO que sobre o imóvel pesam os ônus dos R-2 e R-3 acima. O referido é verdade e dou fé."),
     "esperado": {"R-2": {"situacao": "vigor"}, "R-3": {"situacao": "vigor"}}, "fecho_ok": True},

    {"id": "rodape_de_custas_no_meio_da_alienacao", "o_que": "Certidão escaneada: o rodapé de custas (Emolumentos R$ ...) de cada página cai no meio da alienação e não é o valor",
     "texto": cert(COMPRA + """R-2/M-7.777 - Em 27/11/2026. ALIENAÇÃO FIDUCIÁRIA. Título: CÉDULA DE CRÉDITO BANCÁRIO Nº 40/07777-1. CREDOR: BANCO DO BRASIL S.A. DEVEDOR: [pessoa],
Continua no verso
Daje: 1111-002.000001 | Protocolo: 1234
RATEIO | Total
Emolumentos R$ 57,37 - Taxa de Fiscal R$ 40,74 - FECOM R$ 14,49 - Def. Pública R$ 1,52 - PGE R$ 2,28
FIDUCIANTE: [pessoa]. VALOR TOTAL DA DÍVIDA: R$ 111.525,33, em 8 parcelas, a primeira no valor de R$ 13.940,67, com vencimento final em 19/10/2036.
VALOR DO IMÓVEL PARA EFEITO DE LEILÃO (art. 24, VI, da Lei 9.514/97): R$ 149.381,33. CUSTAS: foi pago o DAJE nº 1111.002.000002 no valor total de R$ 1.076,62, sendo Emolumentos R$ 520,01."""),
     "esperado": {"R-2": {"valor": "R$ 111.525,33", "vencimento": "19/10/2036", "leilao": "R$ 149.381,33", "situacao": "vigor"}}},

    # ------------------------------------------------------------------ casos para a IA completar
    {"id": "ia_valor_por_extenso", "o_que": "Valor só por extenso", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula Rural Hipotecária nº 90/0909-9, emitida em 09/09/2024, para garantia do crédito de duzentos e trinta mil reais, vencimento em 09/09/2032."""),
     "esperado": {"R-2": {"valor": "R$ 230.000,00", "vencimento": "09/09/2032"}}},

    {"id": "ia_credor_fora_da_lista", "o_que": "Credor que não está na lista de bancos", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca de 1º grau dada em garantia à credora AGROCRÉDITO FOMENTO MERCANTIL LTDA., por instrumento particular nº IP-2024-77, emitido em 05/02/2024, valor R$ 180.000,00, vencimento em 05/02/2029."""),
     "esperado": {"R-2": {"credor": "Agrocrédito", "vencimento": "05/02/2029"}}},

    {"id": "ia_vencimento_em_texto_livre", "o_que": "Vencimento escrito de um jeito que as regras não pegam", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula Rural Hipotecária nº 91/0001-1, emitida em 01/03/2024, valor R$ 140.000,00. O título será resgatado integralmente no último dia útil de agosto do ano de 2031, conforme cronograma da cédula."""),
     "esperado": {"R-2": {"vencimento_ano": 2031}}},

    {"id": "ia_ocr_com_ruido", "o_que": "PDF escaneado: letra O no lugar de zero e espaço no meio do valor", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula Rural Hipotecária nº 92/0202-2, emitida em 1O/O2/2O24, valor R$ 1 50.000,00, vencimento em 3O/O6/2O29."""),
     "esperado": {"R-2": {"valor": "R$ 150.000,00", "vencimento": "30/06/2029", "data": "10/02/2024"}}},

    {"id": "ia_credor_pessoa_nao_inventa", "o_que": "Hipoteca a uma pessoa: o nome está escondido e a IA não pode inventar", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - HIPOTECA de 1º grau em favor de Pedro Exemplo Souza, CPF 123.456.789-09, por escritura pública lavrada em 04/04/2023, para garantia da dívida de R$ 60.000,00, com vencimento em 04/04/2028."""),
     "esperado": {"R-2": {"credor_vazio": True, "vencimento": "04/04/2028"}}},

    {"id": "ia_sem_vencimento_nao_inventa", "o_que": "Hipoteca sem prazo escrito: o vencimento fica vazio", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca de 1º grau ao Banco do Nordeste do Brasil S/A, Cédula Rural Hipotecária nº 93/0303-3, emitida em 03/03/2023, valor R$ 95.000,00, nas condições constantes do título."""),
     "esperado": {"R-2": {"vencimento": "", "valor": "R$ 95.000,00"}}},

    {"id": "ia_dois_onus_incompletos", "o_que": "Dois ônus incompletos vão juntos num pedido só", "ia": True,
     "texto": cert(COMPRA + """R-2/M-7.777 - Hipoteca cedular de 1º grau ao Banco do Brasil S.A., Cédula Rural Hipotecária nº 94/0401-1, emitida em 01/04/2024, garantindo o crédito de cento e dez mil reais, vencimento em 01/04/2030.
R-3/M-7.777 - Hipoteca cedular de 2º grau à credora COOPERATIVA AGROINDUSTRIAL VALE VERDE, Cédula Rural Hipotecária nº 94/0402-2, emitida em 02/05/2024, valor R$ 70.000,00, vencimento em 02/05/2029."""),
     "esperado": {"R-2": {"valor": "R$ 110.000,00"}, "R-3": {"credor": "Vale Verde"}}},
]
