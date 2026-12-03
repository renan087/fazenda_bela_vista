# Primeiro deploy da API mobile em produção — roteiro e rollback

O deploy é manual, feito pelo responsável no painel do Render. As migrations do Alembic (0001–0005; a produção está na 0003) rodam
sozinhas no arranque, depois do `create_tables()` legado, com trava consultiva e em transação.

## Antes do merge na `main`

1. **Desligar o deploy automático:** Render → serviço web → Settings → Build & Deploy → *Auto-Deploy* = **Off**.
   O `render.yaml` não define essa opção e o padrão é publicar a cada push na `main`.

## Antes do deploy

1. **Backup completo do banco** em Configuração → Backup. Confirmar status *concluído*, data de hoje e tamanho
   compatível com os anteriores. Se o plano do banco permitir, conferir também a recuperação do próprio Render.
2. **PostgreSQL 13 ou mais novo** (painel do banco no Render). As migrations usam `xid8` e `gen_random_uuid()`.
3. Variáveis de ambiente do serviço:
   - `ENVIRONMENT=production`
   - `MOBILE_ALLOWED_EMAILS` = e-mail da conta liberada. **Vazia ou ausente = app fechado para todos.**
   - `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT_URL`, `R2_BUCKET_NAME=sisfarm-media`
   - SMTP configurado: o primeiro acesso de cada aparelho é confirmado por código no e-mail.
   - `SECRET_KEY` não pode mudar: dela derivam as autorizações offline e as chaves dos cofres.
4. Anotar o commit que está no ar (para o rollback) e escolher horário de pouco uso.

## Deploy

Manual Deploy → *Deploy latest commit*. No log devem aparecer "Esquema do PostgreSQL sincronizado." e
"Migrations do Alembic aplicadas.". Depois: `/health` e `/api/m1/health` respondendo.

Se uma tabela estiver em uso, o arranque falha em segundos **sem alterar o banco** e o Render mantém a versão
anterior. Basta tentar de novo.

## Rollback

| Situação | O que fazer |
| --- | --- |
| Problema só no app | Esvaziar `MOBILE_ALLOWED_EMAILS` e reiniciar: a API mobile fecha, o web continua. |
| Problema no web | Render → *Rollback* para o commit anotado. **Não é preciso mexer no banco:** a versão anterior lê e grava normalmente no esquema novo. |
| Problema nos gatilhos | Depois do rollback do código, `alembic downgrade base` remove gatilhos e tabelas do app. **Apaga aparelhos, fila e registros de fotos do app**; os dados da fazenda ficam. Só com decisão explícita. |
| Dado corrompido | Restaurar o backup em um banco **novo**, conferir e apontar o serviço para ele. Nunca restaurar por cima. |

Manter `MEDIA_ORPHAN_SWEEP_ENABLED` desligada (padrão): após uma restauração, a varredura apagaria do R2 fotos
enviadas depois do backup.

Depois de restaurar um backup, forçar carga completa nos aparelhos (eles podem ter registros posteriores):

```sql
INSERT INTO sync_state (key, value) VALUES ('pruned_before_txid', pg_snapshot_xmin(pg_current_snapshot())::text)
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
```

## O que foi ensaiado (02/12/2026, PostgreSQL 17 local e 16.16 no GitHub Actions)

Banco criado pelo **código da `main`** (esquema legado), com 41 mil registros e fotos. Não foi usado o banco de
produção: versão do PostgreSQL, volume e particularidades dele ainda precisam ser conferidos no painel.

- Deploy: migrations em cerca de 1 s; conteúdo das 5 tabelas afetadas idêntico antes e depois; nenhum evento falso.
- Versão antiga sobre o banco migrado: criar, alterar, consultar e excluir.
- `downgrade base`, versão antiga de novo e novo `upgrade`.
- Tabela ocupada: falha limpa, sem trava presa; a tentativa seguinte migra.
- Exclusão de uma fazenda inteira com os gatilhos ativos.
- Restauração do backup anterior e do dump no formato da rotina de produção (SQL puro), já migrado.
- Corrigido no ensaio: cursor de sincronização à frente do servidor (banco restaurado) agora força carga completa.
- Corrigido na regressão com o R2 de desenvolvimento: a limpeza de anexos quebrava nas operações de adubação, e a
  varredura de objetos sem registro passou a vir desligada.
- PostgreSQL 16.16 (mesma versão principal da produção), a partir do commit `90bfd15`: deploy, versão antiga sobre o banco
  migrado, downgrade, novo deploy e 70 testes mobile. Backup de referência antes do deploy: nº 89 (02/12/2026 13:23, 91,48 MB).
