---
title: Como registrar compra de insumos e combustíveis (entrada + financeiro)
category: Insumos e máquinas
journey: financeiro
level: essencial
read_time: 3
menu_path: "Insumos e máquinas › Visão geral › Nova compra"
path: /insumos/comprados/nova
write: write.inputs
pezinho_can_execute: true
summary: "Lance compras de fertilizantes, defensivos e combustíveis dando entrada automática no estoque e gerando as parcelas no financeiro."
aliases:
  - registrar compra
  - comprar insumo
  - entrada de estoque
  - compra de diesel
  - compra de adubo
  - nota fiscal de compra
  - lote e validade
prerequisites:
  - Fazenda e safra ativa selecionadas
  - Permissão de edição em Insumos
related:
  - movimentar-estoque
  - contas-pagar-receber
  - conversar-com-pezinho
demo_gif:
  file: compra.gif
  caption: "Registro de compra de insumo informando produto, quantidade, valor e forma de pagamento."
---

Registrar suas compras no SiSFarm alimenta automaticamente o **Estoque** (com rastreabilidade de lote, fabricante e validade) e lança o pagamento à vista, no cartão ou parcelado em **Contas a pagar e receber**.

## Passo a passo

### 1. Abra Nova compra de insumo (ou envie a nota ao Pezinho)
No menu lateral, acesse **Insumos e máquinas › Visão geral** (ou **Estoque**) e clique em **Nova compra** (no celular: **Registrar › Compra de insumo**).

![Formulário de Nova compra de insumos e combustíveis](nova-compra.webp)

### 2. Escolha o produto, a quantidade e o valor
Selecione um item já cadastrado ou cadastre um novo produto (informando tipo, categoria e unidade). Digite o número de embalagens, o conteúdo de cada uma (ex.: *10 sacos de 50 kg* ou *200 L de Diesel S10*) e o valor pago.

### 3. Informe pagamento, rastreabilidade e salve
Escolha a condição de pagamento (**À vista**, **Cartão**, **Boleto** ou **Parcelado**), preencha revenda, fabricante, lote e validade quando aplicável (insumos agrícolas) e clique em **Salvar**.

## O que vale saber
- **Atalho com o Pezinho:** você pode tirar foto da nota fiscal ou mandar áudio/texto para o **Pezinho** (*"Comprei 200 L de Diesel S10 por R$ 1.240 à vista hoje"*). Ele lê a nota, monta o lançamento e só grava depois que você conferir e confirmar.
- Cada compra cria um lote próprio para o controle de custo médio e baixa **FIFO**.

## Como conferir o resultado
O saldo do produto sobe imediatamente em **Insumos e máquinas › Estoque** e as parcelas/despesas aparecem em **Financeiro › Contas a pagar e receber**.

## Problemas comuns

### Meu cartão ou conta bancária não aparece na compra
Cadastre primeiro o cartão ou conta bancária em **Financeiro › Contas a pagar e receber** para selecioná-lo nas compras parceladas ou no cartão.
