"""Lista pronta de contas comuns na fazenda: sugere nome, fornecedor, categoria e repetição. Nunca traz valor."""

from __future__ import annotations

import re
from typing import Any

# (tipo, nome, fornecedor, categoria, outras palavras, repete a cada N meses, estados)
# Só entram com fornecedor por estado as empresas confirmadas em consulta; nos demais estados a conta vem sem fornecedor.
READY_ACCOUNTS: list[tuple[str, str, str, str, str, int, str]] = [
    ("out", "Conta de luz", "Cemig", "Energia Elétrica", "energia eletrica forca", 1, "MG"),
    ("out", "Conta de luz", "Energisa", "Energia Elétrica", "energia eletrica forca", 1, "MG MT MS PB SE AC"),
    ("out", "Conta de luz", "CPFL", "Energia Elétrica", "energia eletrica forca", 1, "SP RS"),
    ("out", "Conta de luz", "Enel", "Energia Elétrica", "energia eletrica forca", 1, "SP RJ CE"),
    ("out", "Conta de luz", "EDP", "Energia Elétrica", "energia eletrica forca", 1, "ES SP"),
    ("out", "Conta de luz", "Neoenergia Coelba", "Energia Elétrica", "energia eletrica forca", 1, "BA"),
    ("out", "Conta de luz", "Equatorial", "Energia Elétrica", "energia eletrica forca", 1, "GO MA PA PI AL RS"),
    ("out", "Conta de luz", "Light", "Energia Elétrica", "energia eletrica forca", 1, "RJ"),
    ("out", "Conta de luz", "Neoenergia Pernambuco", "Energia Elétrica", "energia eletrica forca", 1, "PE"),
    ("out", "Conta de luz", "Amazonas Energia", "Energia Elétrica", "energia eletrica forca", 1, "AM"),
    ("out", "Conta de luz", "Roraima Energia", "Energia Elétrica", "energia eletrica forca", 1, "RR"),
    ("out", "Conta de água", "Copasa", "Compra de Água", "esgoto saneamento", 1, "MG"),
    ("out", "Conta de água", "Sabesp", "Compra de Água", "esgoto saneamento", 1, "SP"),
    ("out", "Conta de água", "Cesan", "Compra de Água", "esgoto saneamento", 1, "ES"),
    ("out", "Conta de água", "Sanepar", "Compra de Água", "esgoto saneamento", 1, "PR"),
    ("out", "Conta de água", "Embasa", "Compra de Água", "esgoto saneamento", 1, "BA"),
    ("out", "Conta de água", "Saneago", "Compra de Água", "esgoto saneamento", 1, "GO"),
    ("out", "Internet", "Starlink", "Comunicação (Telefone, Internet)", "satelite antena", 1, ""),
    ("out", "Internet rural", "", "Comunicação (Telefone, Internet)", "wifi radio fibra provedor", 1, ""),
    ("out", "Celular", "Vivo", "Comunicação (Telefone, Internet)", "telefone chip internet plano", 1, ""),
    ("out", "Celular", "Claro", "Comunicação (Telefone, Internet)", "telefone chip internet plano", 1, ""),
    ("out", "Celular", "TIM", "Comunicação (Telefone, Internet)", "telefone chip internet plano", 1, ""),
    ("out", "Contador", "", "Serviços Terceirizados", "contabilidade escritorio", 1, ""),
    ("out", "Sistema de gestão", "", "Outras Despesas Administrativas", "software programa assinatura aplicativo", 1, ""),
    ("out", "Material de escritório", "", "Outras Despesas Administrativas", "papel impressora", 0, ""),
    ("out", "Diesel", "", "Combustíveis", "combustivel posto s10 oleo", 0, ""),
    ("out", "Gasolina", "", "Combustíveis", "combustivel posto", 0, ""),
    ("out", "Óleo e graxa", "", "Lubrificantes", "lubrificante motor", 0, ""),
    ("out", "Revisão do trator", "", "Manutenção de Máquinas e Equipamentos", "oficina mecanico conserto manutencao", 0, ""),
    ("out", "Conserto de roçadeira", "", "Manutenção de Máquinas e Equipamentos", "oficina rocadeira", 0, ""),
    ("out", "Pneus", "", "Peças de Máquinas e Equipamentos", "borracharia trator", 0, ""),
    ("out", "Bateria", "", "Peças de Máquinas e Equipamentos", "trator", 0, ""),
    ("out", "Filtros", "", "Peças de Máquinas e Equipamentos", "trator", 0, ""),
    ("out", "Adubo", "", "Fertilizantes", "fertilizante npk", 0, ""),
    ("out", "Ureia", "", "Fertilizantes", "adubo nitrogenio", 0, ""),
    ("out", "Adubo foliar", "", "Fertilizantes", "boro zinco", 0, ""),
    ("out", "Calcário", "", "Corretivos de Solo", "calagem", 0, ""),
    ("out", "Gesso agrícola", "", "Corretivos de Solo", "gessagem", 0, ""),
    ("out", "Mudas de café", "", "Sementes e Mudas", "viveiro plantio", 0, ""),
    ("out", "Herbicida", "", "Herbicida", "mato veneno glifosato", 0, ""),
    ("out", "Fungicida", "", "Fungicida", "ferrugem veneno", 0, ""),
    ("out", "Inseticida", "", "Inseticida", "broca bicho mineiro veneno", 0, ""),
    ("out", "Adjuvante", "", "Adjuvante", "espalhante oleo mineral", 0, ""),
    ("out", "Análise de solo", "", "Serviços Terceirizados", "laboratorio folha amostra", 0, ""),
    ("out", "Agrônomo", "", "Serviços Terceirizados", "assistencia tecnica consultoria", 1, ""),
    ("out", "Colheita terceirizada", "", "Serviços Terceirizados", "colhedora maquina panha", 0, ""),
    ("out", "Pulverização com drone", "", "Serviços Terceirizados", "aplicacao", 0, ""),
    ("out", "Diárias", "", "Serviços Terceirizados", "diarista trabalhador mao de obra", 0, ""),
    ("out", "Frete", "", "Fretes", "carreto caminhao transporte", 0, ""),
    ("out", "Secagem do café", "", "Secagem de Grãos", "secador lenha", 0, ""),
    ("out", "Beneficiamento do café", "", "Outros Itens", "beneficio limpeza rebeneficio", 0, ""),
    ("out", "Sacaria", "", "Outros Itens", "saco embalagem big bag", 0, ""),
    ("out", "Peças da irrigação", "", "Irrigação", "gotejo mangueira bomba", 0, ""),
    ("out", "Arrendamento de terra", "", "Arrendamento de Terra", "aluguel area", 0, ""),
    ("out", "ITR", "Receita Federal", "Impostos (IPTU, ITR, etc.)", "imposto territorial rural terra", 12, ""),
    ("out", "IPVA", "", "Impostos (IPTU, ITR, etc.)", "imposto veiculo carro caminhonete", 12, ""),
    ("out", "CCIR", "Incra", "Taxas", "certificado imovel rural", 12, ""),
    ("out", "Contribuição sindical rural", "", "Taxas", "sindicato", 12, ""),
    ("out", "Licença ambiental", "", "Taxas", "outorga meio ambiente", 0, ""),
    ("out", "FGTS", "", "Encargos Sociais", "funcionario folha", 1, ""),
    ("out", "INSS", "", "Encargos Sociais", "funcionario folha previdencia", 1, ""),
    ("out", "Seguro da lavoura", "", "Seguros", "safra geada granizo", 0, ""),
    ("out", "Seguro do trator", "", "Seguros", "maquina", 0, ""),
    ("out", "Seguro do carro", "", "Seguros", "veiculo caminhonete", 0, ""),
    ("out", "Reforma de cerca", "", "Manutenção de Benfeitorias", "arame mourao", 0, ""),
    ("out", "Reforma do terreiro", "", "Manutenção de Benfeitorias", "pedreiro cimento obra", 0, ""),
    ("out", "Material de construção", "", "Manutenção de Benfeitorias", "cimento obra tijolo", 0, ""),
    ("out", "Tarifa do banco", "", "Encargos Financeiros (Juros, Taxas e Multas)", "manutencao conta pacote", 1, ""),
    ("out", "EPI", "", "Despesas Diversas", "bota luva equipamento protecao", 0, ""),
    ("out", "Viagem", "", "Despesas com Viagens", "hotel pedagio passagem", 0, ""),
    ("in", "Venda de café", "", "Venda Agrícola", "saca safra exportadora cooperativa", 0, ""),
    ("in", "Venda de milho", "", "Venda Agrícola", "graos saca", 0, ""),
    ("in", "Venda de leite", "", "Venda Pecuária", "laticinio", 1, ""),
    ("in", "Venda de gado", "", "Venda Pecuária", "boi bezerro vaca", 0, ""),
    ("in", "Aluguel de pasto", "", "Receita de Aluguel ou Arrendamento", "arrendamento gado", 1, ""),
    ("in", "Arrendamento recebido", "", "Receita de Aluguel ou Arrendamento", "terra area", 0, ""),
    ("in", "Aluguel de máquina", "", "Receita de Aluguel ou Arrendamento", "trator colhedora", 0, ""),
    ("in", "Serviço prestado", "", "Outras Receitas Operacionais", "maquina vizinho", 0, ""),
    ("in", "Sobras da cooperativa", "", "Receita de Juros, Dividendos e Lucros", "distribuicao", 0, ""),
    ("in", "Rendimento da aplicação", "", "Receita de Juros, Dividendos e Lucros", "juros poupanca", 0, ""),
]

UFS = frozenset("AC AL AM AP BA CE DF ES GO MA MG MS MT PA PB PE PI PR RJ RN RO RR RS SC SE SP TO".split())


def farm_uf(location: str | None) -> str:
    """Estado da fazenda, lido do fim do endereço ("MG", "Cidade, MG", "Cidade - MG"). Vazio se não der para saber."""
    words = re.findall(r"[A-Za-zÀ-ÿ]+", location or "")
    return words[-1] if words and words[-1] in UFS else ""


def ready_accounts(location: str | None) -> list[list[Any]]:
    uf = farm_uf(location)
    found = {title for _, title, _, _, _, _, ufs in READY_ACCOUNTS if ufs and uf in ufs.split()}
    out: list[list[Any]] = []
    generic: set[str] = set()
    for kind, title, who, category, words, months, ufs in READY_ACCOUNTS:
        if not ufs or uf in ufs.split():
            out.append([kind, title, who, category, words, months])
        elif title not in found and title not in generic:
            generic.add(title)
            out.append([kind, title, "", category, words, months])
    return out
