# E-mail pelo Amazon SES

Camada única de envio (`app/services/email_delivery.py`) com dois provedores, escolhidos só por variável:

| Variável | Valores | Vale para |
|---|---|---|
| `EMAIL_PROVIDER` | `smtp` (padrão) ou `ses` | e-mails do sistema (código de acesso, senha, avisos, backup, assinaturas) |
| `MARKETING_EMAIL_PROVIDER` | vazio (= o mesmo), `smtp` ou `ses` | réguas e campanhas do Marketing |

`smtp` é o envio de sempre pelas variáveis `SMTP_*` (Brevo ou Amelu). Desde 08/12/2026 todos os envios saem pelo
SES (`EMAIL_PROVIDER=ses`, `MARKETING_EMAIL_PROVIDER=ses`); o SMTP fica só para rollback e para a salvaguarda.

### Categorias

| Categoria | O que é | Limites do Marketing |
|---|---|---|
| `seguranca` | código de acesso e 2FA (web e app), código de cadastro, redefinição e troca de senha, senha inicial do admin, códigos de assinatura de documentos | nunca |
| `transacional` | boas-vindas, cobrança/Pix, teste grátis, convites de assinatura, pedidos de acesso/plano/exclusão, alerta de backup | nunca |
| `marketing` | réguas, campanhas e "Enviar teste para mim" | limite do dia/mês, aumento gradual, suspensão, 90% da cota do SES |

A categoria sai do contexto do envio (`email_service.email_category`) e vai como etiqueta `categoria` no SES. A
reputação do cartão do Marketing conta só `marketing` (sem os testes "para mim"); devoluções e reclamações de
qualquer categoria entram na lista de bloqueio, que vale só para o Marketing — e-mail de segurança nunca é barrado.

### Salvaguarda do SMTP

**Desligada em produção** (`EMAIL_SMTP_FALLBACK=false`): todo envio sai só pela AWS. Se ligada, cobre apenas falha
de **configuração** nossa num e-mail `seguranca` ou `transacional` (SES sem variáveis, credencial inválida,
conjunto de configuração inexistente — nada saiu): o mesmo e-mail vai pelo SMTP e o log mostra
"SES recusou ... enviado pelo SMTP (salvaguarda)". Restrições do SES (conta pausada, mensagem rejeitada, limites,
lista de supressão da conta, AccessDenied da política IAM) **nunca** são contornadas. Resposta inconclusiva (tempo esgotado) nunca é reenviada. O
Marketing nunca usa a salvaguarda. Desligar: `EMAIL_SMTP_FALLBACK=false`.

## Variáveis

Já cadastradas no Render: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION=us-east-1`,
`AWS_SES_FROM_EMAIL=noreply@sisfarm.com.br`, `AWS_SES_FROM_NAME=SiSFarm`,
`AWS_SES_CONFIGURATION_SET=my-first-configuration-set`.

Novas (opcionais, com padrão):

| Variável | Padrão | Para quê |
|---|---|---|
| `AWS_SES_SNS_TOPIC_ARN` | — (webhook responde 503) | tópico autorizado no webhook |
| `EMAIL_PROVIDER` | `smtp` | provedor dos e-mails do sistema |
| `MARKETING_EMAIL_PROVIDER` | vazio | provedor do Marketing |
| `EMAIL_SMTP_FALLBACK` | `true` | salvaguarda do SMTP para e-mails do sistema |
| `AWS_SES_DAILY_QUOTA` | `50000` | cota da conta em 24 h |
| `AWS_SES_MAX_SEND_RATE` | `12` | e-mails por segundo no total (a conta permite 14) |
| `AWS_SES_MARKETING_MAX_RATE` | `6` | teto do Marketing; o resto fica para o transacional |
| `AWS_SES_PRICE_PER_1000_USD` | `0.10` | estimativa de custo |

Sem conflito com o Cloudflare R2: o cliente S3 do R2 (`media_storage.py`) passa chave, segredo, endpoint e
região próprios (`R2_*`); o cliente do SES também passa as credenciais explicitamente e nunca usa a cadeia padrão
do boto3.

## Webhook (Amazon SNS)

- URL: `https://app.sisfarm.com.br/api/webhooks/amazon-ses`
- ARN esperado: `arn:aws:sns:us-east-1:681323454222:sisfarm-ses-notifications`

Inscrição HTTPS (depois do deploy e com `AWS_SES_SNS_TOPIC_ARN` no Render):

1. Render → serviço `fazenda-bela-vista-web` → Environment: `AWS_SES_SNS_TOPIC_ARN=arn:aws:sns:us-east-1:681323454222:sisfarm-ses-notifications` → salvar (reinicia).
2. Console AWS → região **us-east-1** → SNS → Topics → `sisfarm-ses-notifications` → **Create subscription**.
3. Protocol **HTTPS**; Endpoint `https://app.sisfarm.com.br/api/webhooks/amazon-ses`.
4. Deixe **Enable raw message delivery desmarcado** (o webhook confere a assinatura do envelope do SNS).
5. Create subscription. O SiSFarm confere a assinatura e confirma sozinho; em segundos a inscrição muda de
   *Pending confirmation* para *Confirmed*. Se ficar pendente, veja o log do Render (`Webhook do SES recusado: …`).
6. No SES → Configuration sets → `my-first-configuration-set` → Event destinations → `sisfarm-email-events`:
   confira que aponta para esse tópico com Send, Delivery, Bounce, Complaint, Reject, Delivery delay,
   Rendering failure e Subscription marcados. Rastreio de aberturas e cliques do SES continua **desligado**.

O tópico precisa permitir publicação pelo SES (política criada pelo assistente do Configuration Set). O usuário
`sisfarm-ses-api` não precisa de nenhuma permissão de SNS.

## Ativação gradual

1. **Deploy** com tudo em `smtp` (nada muda para ninguém). Configure o webhook (acima).
2. **Teste interno**: Marketing → Configurações de envio → "Enviar um e-mail de teste para mim" com
   `MARKETING_EMAIL_PROVIDER=ses`. Confira o "Mostrar original" (SPF/DKIM/DMARC `pass`, links `app.sisfarm.com.br`).
3. **Marketing no SES**: `MARKETING_EMAIL_PROVIDER=ses`, limite diário baixo (ex.: 50) e aumento gradual
   começando em 20–50. O teto dobra no máximo uma vez por dia, só com os indicadores bons.
4. Acompanhe por uma semana: devoluções < 1%, reclamações < 0,05%. Em 2% / 0,1% o Marketing pausa sozinho.
5. **Sistema no SES**: `EMAIL_PROVIDER=ses`. Teste código de acesso e redefinição de senha logo depois.
6. Só então pensar em desligar Brevo/Amelu (outra etapa, com aprovação).

## Rollback

- Imediato, sem mudar código: `EMAIL_PROVIDER=smtp` e/ou `MARKETING_EMAIL_PROVIDER=smtp` no Render + deploy
  (variável salva sem deploy não vale).
- Pausar só o Marketing: Configurações de envio → E-mail "Simulado".
- O código antigo pode voltar por `git revert` do commit da integração; as tabelas novas (`email_deliveries`,
  `email_suppressions`, `email_webhook_events`) e as colunas novas podem ficar — nada antigo depende delas.
- Mensagens "Sem confirmação" (resposta do SES não chegou) nunca são reenviadas sozinhas: confira e use
  "Mandar de novo mesmo assim" na aba Seguradas, se for o caso.

## Esquema

Sem Alembic (são tabelas do web): `create_all` cria `email_deliveries`, `email_suppressions`,
`email_webhook_events`; `_sync_schema` adiciona em `marketing_settings` os limites (`email_daily_limit`,
`email_monthly_limit`, `email_warmup_initial`, `email_warmup_start`, `email_suspended_reason`,
`email_suspended_at`) e `marketing_messages.delivery_status`. Tudo roda sozinho no boot.
