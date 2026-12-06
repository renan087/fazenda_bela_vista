"""Equipe e diárias: regras usadas pelo web, pelo Pezinho e (depois) pelo app.

- access: permissões separadas, conferidas aqui e não só na tela.
- rates: valores com vigência (o passado nunca muda).
- fixed_cost: custo do dia dos fixos (apropriação gerencial, não folha).
- allocation: rateio entre setores com soma exata.
- entries: apontamento do dia (prévia → confirmação).
- advances: vales, inclusive acima do saldo, com dívida transportada.
- settlements: acerto do período, ligado ao Financeiro sem duplicar custo.
"""

FINANCE_SOURCE = "Equipe e diárias"
ADVANCE_CATEGORY = "Adiantamento a trabalhadores"
LABOR_CATEGORY = "Mão de obra"
