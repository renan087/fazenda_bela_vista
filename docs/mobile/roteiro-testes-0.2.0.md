# Roteiro de testes — SiSFarm Mobile 0.2.0 em produção

Fazer **depois** do backup e do deploy da `main` no Render. Marque **S** (smartphone) e **T** (tablet) em cada item.
Onde falhar, anote: aparelho, horário, o que tocou e a mensagem (uma foto da tela ajuda).

**Os testes gravam dados reais.** Use quantidades pequenas, escreva `TESTE` nas observações e limpe no fim (parte 13).
Se puder, use no web uma máquina, um insumo e um agendamento criados só para o teste.

## 1. Antes de atualizar (no app antigo)

| Passo | Esperado | S | T |
|---|---|---|---|
| Conferir se o app antigo abre com o PIN e anotar a versão atual | Abre normalmente | | |
| Tocar na faixa de sincronização | "Tudo enviado" | | |
| Ligar o modo avião e registrar uma chuva de 0,10 mm com observação `TESTE` | 1 aguardando envio | | |

Essa chuva parada serve para provar que a atualização não apaga dados.

## 2. Atualizar para a 0.2.0

| Passo | Esperado | S | T |
|---|---|---|---|
| Abrir o APK `sisfarm-0.2.0-producao.apk` e tocar em **Atualizar** | Instala por cima. **Nunca desinstale o app antigo:** isso apaga os dados do aparelho | | |
| Se aparecer erro de assinatura ou conflito | **Pare e me avise.** Não desinstale | | |
| Abrir ainda em modo avião e digitar o mesmo PIN | Entra sem pedir login; a chuva `TESTE` continua aguardando | | |
| Desligar o modo avião e não tocar em nada | A chuva sobe sozinha em até 1 minuto e aparece uma vez só no web | | |
| Na Início e em Mais | Aparecem Estoque, Máquinas e Colheita (conforme a permissão do usuário) | | |

## 3. Entrada e segurança

| Passo | Esperado | S | T |
|---|---|---|---|
| Fechar o app e abrir de novo com o PIN | Abre rápido, sem espera de vários segundos | | |
| Errar o PIN uma vez | Recusa e deixa tentar de novo | | |
| Desbloquear com a digital (se o aparelho tiver) | Abre | | |
| Trocar de fazenda e voltar | Os dados mudam junto com a fazenda | | |

## 4. Fazenda, safra e setores

| Passo | Esperado | S | T |
|---|---|---|---|
| Aba Fazenda: abrir a safra e um setor | Área, plantas e variedade iguais ao web | | |
| Repetir em modo avião | Abre igual | | |

## 5. Chuva

| Passo | Esperado | S | T |
|---|---|---|---|
| Registrar chuva em dois setores, com foto da câmera | Mostra o dia e o mês antes → depois; a foto sobe | | |
| Corrigir o valor e depois excluir um dos registros | O web acompanha as duas mudanças | | |
| No web, em Chuva e alertas, abrir a leitura que ficou | Bloco "Fotos do campo" com a foto; ela amplia | | |

## 6. Irrigação

| Passo | Esperado | S | T |
|---|---|---|---|
| Registrar pelo tempo em um setor | Volume igual no app e no web | | |
| Registrar pelo hidrômetro em dois setores, automático e manual | O total é dividido; no manual só libera quando a soma fecha | | |
| Setor sem vazão cadastrada, pelo tempo | Pede os litros | | |

## 7. Pragas e doenças

| Passo | Esperado | S | T |
|---|---|---|---|
| Fazer uma ronda com foto e tocar em "Conferir ronda" logo após a foto | O botão espera a foto; nada se perde | | |
| Fechar o app no meio da ronda e voltar | A ronda continua de onde parou | | |
| Registrar uma ocorrência avulsa e uma reinspeção | Foco e histórico corretos no web | | |
| No web, abrir o foco | "Fotos do campo" com a foto da ronda | | |

## 8. Adubação e Agenda

| Passo | Esperado | S | T |
|---|---|---|---|
| Confirmar um agendamento com quantidade diferente da planejada | Estoque antes → depois; a baixa bate no web | | |
| Adiar outro agendamento | Nova data no web | | |
| Registrar uma aplicação sem agendamento | Aparece em Adubação no web | | |

## 9. Estoque

| Passo | Esperado | S | T |
|---|---|---|---|
| Registrar uso de um item em um setor | Saldo igual no app e no web | | |
| Registrar uso maior que o saldo | Fica retido com explicação; "Tentar agora" funciona depois da entrada no web | | |
| Contar um item, sair, voltar ao rascunho e confirmar | A contagem continua; a diferença é ajustada | | |
| Smartphone e tablet: usar o mesmo item ao mesmo tempo | O saldo final desconta os dois usos | | |

## 10. Máquinas e manutenções

| Passo | Esperado | S | T |
|---|---|---|---|
| Abastecer pelo tanque | Baixa o combustível do estoque | | |
| Abastecer pelo posto: **só com um abastecimento verdadeiro** (ainda não dá para desfazer no web) | Não mexe no estoque; aparece na ficha da máquina | | |
| Registrar leitura do horímetro ou km | A leitura aparece na ficha da máquina no web | | |
| No web, na ficha, corrigir essa leitura e excluir outra de teste | Mostra o que muda nas revisões; o valor volta certo no app após sincronizar | | |
| Registrar defeito com foto | Vira manutenção no web, com "Fotos do campo" | | |
| Concluir uma manutenção com peça do estoque e adiar outra | Baixa da peça e nova data no web | | |
| Revisão só por horas ou km | Vence pela leitura, sem data inventada, no app e no web | | |

## 11. Colheita

| Passo | Esperado | S | T |
|---|---|---|---|
| Registrar em litros e em sacas, uma delas com foto | Estimativa e total do setor antes → depois; código do lote criado | | |
| Smartphone e tablet: registrar ao mesmo tempo | Códigos de lote diferentes | | |
| No web, abrir o lote | "Fotos do campo" com a foto | | |
| Setor fora da safra | Fica retido até incluir o setor na safra pelo web | | |

## 12. Sinal ruim, fotos e tela

| Passo | Esperado | S | T |
|---|---|---|---|
| Em modo avião, registrar um item de cada módulo, fechar o app e reabrir | Tudo continua aguardando envio | | |
| Ligar a internet | Tudo sobe uma vez só; os totais da tela não piscam nem dobram | | |
| Em local de sinal fraco, registrar com foto | O registro sobe; a foto pode demorar, sem travar o app | | |
| Formulários com teclado aberto | O teclado não cobre o campo nem o botão | | |
| Tablet em pé e deitado (o app é feito para uso em pé) | Nada cortado nem ilegível | | |
| Letra do aparelho no tamanho grande | Botões e números continuam legíveis | | |
| Usuário com permissão limitada | Só vê os módulos liberados; no web, não vê fotos de outros módulos | | |

## 13. Limpeza no web

1. Chuva, irrigação, focos de praga e lotes `TESTE`: excluir em cada tela.
2. Usos e abastecimentos pelo tanque: desfazer em Estoque › Movimentações.
3. Leituras: excluir na ficha da máquina.
4. Contagem: fazer nova contagem com o valor verdadeiro.
5. Adubações e manutenções de teste: excluir e conferir se o estoque voltou.

## Resultado

Aprovado quando a parte 2 estiver completa nos dois aparelhos e não houver perda, duplicação ou valor diferente do web.
Problemas só de aparência: anotar para a remodelagem visual.
