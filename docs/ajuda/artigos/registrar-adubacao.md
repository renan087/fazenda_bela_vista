---
title: Como registrar uma adubação com baixa automática no estoque
category: Lavoura e clima
journey: lavoura
level: essencial
read_time: 3
menu_path: "Lavoura › Adubação › Nova adubação"
path: /fertilizacao/nova
write: write.operations
redirect_from:
  - consultar-adubacao
summary: "Lance aplicações de adubos e fertilizantes por talhão com baixa automática FIFO no estoque e cálculo de custo."
aliases:
  - adubação
  - adubar
  - fertilização
  - lançar adubo
  - aplicação de fertilizante
  - consultar adubação
  - baixa fifo
prerequisites:
  - Fazenda, safra ativa e talhão cadastrados
  - Insumo com saldo disponível em estoque (se quiser dar baixa automática)
  - Permissão de edição em Lavoura
related:
  - consultar-agenda
  - movimentar-estoque
  - custos-por-setor
demo_gif:
  file: adubacao.gif
  caption: "Registro de adubação selecionando talhão, insumo, quantidade e confirmação."
---

Registrar suas adubações no SiSFarm mantém o histórico nutricional de cada talhão, dá baixa automática no estoque pelo método FIFO (primeiro lote que entrou sai primeiro) e apropria o custo corretamente na safra.

## Passo a passo

### 1. Abra o formulário de Nova adubação
No menu lateral, vá em **Lavoura › Adubação** e clique em **Nova adubação** (no celular, você também pode tocar em **Registrar › Adubação**).

### 2. Selecione o talhão, a data e o produto
Escolha o **talhão** (ou setores) que recebeu a aplicação, informe a **data**, selecione o **insumo** do seu estoque e informe a quantidade aplicada.

![Formulário de registro de adubação por talhão](nova-adubacao.webp)

### 3. Confira o impacto no estoque e salve
Revise a quantidade total, o saldo restante do insumo e o custo calculado, então clique em **Salvar**.

## O que vale saber
- A baixa no estoque usa **FIFO**: o sistema consome primeiro os lotes mais antigos comprados, calculando o custo real da aplicação.
- Você pode consultar todas as aplicações já feitas pelo histórico de **Lavoura › Adubação** ou perguntando ao Pezinho (*"quais adubações fiz no talhão X?"*).

## Como conferir o resultado
O lançamento aparece na lista de **Lavoura › Adubação**, o saldo do insumo diminui automaticamente em **Insumos e máquinas › Estoque** e o valor entra em **Financeiro › Custos por setor**.

## Problemas comuns

### O fertilizante não aparece na lista de insumos
Cadastre primeiro a compra ou entrada do produto em **Insumos e máquinas › Estoque** (ou peça ao Pezinho para lançar a compra).

### Saldo insuficiente no estoque
Confira se todas as compras daquele adubo já foram lançadas no sistema. Se faltar lançar uma nota fiscal de compra, registre a entrada primeiro.
