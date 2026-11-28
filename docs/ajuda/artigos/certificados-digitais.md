---
title: Como gerenciar certificados digitais na Central de Certificados
category: Documentos digitais
journey: avancado
level: avancado
read_time: 2
menu_path: "Documentos › Central de Certificados"
path: /certificados-digitais
summary: "Cadastre, verifique validade e gerencie certificados digitais A1 (.pfx/.p12) usados em assinaturas e processos fiscais."
aliases:
  - certificados digitais
  - certificado a1
  - central de certificados
  - pfx
  - p12
  - validade do certificado
prerequisites:
  - Arquivo do certificado digital A1 (.pfx ou .p12) e respectiva senha
related:
  - assinatura-digital
  - notas-fiscais
  - alterar-perfil-e-seguranca
---

A **Central de Certificados** guarda com segurança os certificados digitais A1 da fazenda ou do produtor, exibindo titular, CNPJ/CPF e data de vencimento para você nunca ser pego de surpresa.

## Passo a passo

### 1. Abra Documentos › Central de Certificados
No menu lateral, clique em **Documentos › Central de Certificados**.

![Tela da Central de Certificados com lista de certificados cadastrados e validade](certificados.webp)

### 2. Cadastre ou renove um certificado A1
Clique em **Adicionar certificado**, selecione o arquivo `.pfx` ou `.p12`, informe a senha do certificado e clique em **Salvar**. O SiSFarm valida o arquivo automaticamente e exibe a data de expiração.

## O que vale saber
- Quando um certificado estiver próximo do vencimento, a tela exibe um alerta visual para você providenciar a renovação.
- Certificados vencidos não podem ser usados para novas assinaturas digitais.

## Como conferir o resultado
O certificado aparece como **Ativo** na lista com o nome do titular e a data de validade.

## Problemas comuns

### Erro de senha inválida ao subir o certificado
Verifique se a senha do arquivo `.pfx`/`.p12` não tem espaços no início ou fim e se maiúsculas/minúsculas estão corretas.
