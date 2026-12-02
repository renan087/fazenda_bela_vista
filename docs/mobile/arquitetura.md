# SiSFarm Mobile — arquitetura do backend (API `/api/m1`)

Documento vivo. Registra decisões, contratos e como operar. App: repositório `renan087/sisfarm-mobile`.

## Visão geral

```
App (Expo/RN, SQLite cifrado)  ──HTTPS──▶  FastAPI /api/m1  ──▶  PostgreSQL (Render)
        │                                        │
        └──── PUT direto (URL assinada) ───────▶ Cloudflare R2 (anexos novos)
```

- O app é **Offline First**: lê e grava no SQLite local; uma fila (`outbox`) envia as operações.
- O servidor é a autoridade: revalida permissão, plano e regra de negócio em **cada operação**.
- Código: `app/api/mobile/` (rotas), `app/services/mobile/` (escopo, tokens, login, sincronização,
  entidades), `app/services/media_storage.py` (R2), `app/services/rainfall.py` (regras da chuva,
  compartilhadas com o web).

## Decisões (com o porquê)

| Tema | Decisão | Por quê |
|---|---|---|
| Cursor de sincronização | `xid8` da transação + horizonte `pg_snapshot_xmin(pg_current_snapshot())` | Uma sequence é gerada fora da ordem de confirmação: uma transação lenta pode confirmar um número menor depois que o app já passou dele (perda silenciosa). Com o horizonte, nenhuma transação aberta fica para trás. Teste: `test_pull_never_skips_a_transaction_that_commits_late`. |
| Captura de mudanças | Gatilhos do PostgreSQL (`sync_changes`) em vez de listener do SQLAlchemy | Gatilho vê tudo: ORM, `update()/delete()` em massa, SQL direto, `ON DELETE SET NULL/CASCADE`. `TRUNCATE` é bloqueado (não gera evento por linha). `version` e `updated_at` são mantidos pelo gatilho. |
| Exclusão | Exclusão física continua no web; o gatilho grava a exclusão no log | Evita `deleted_at` espalhado em todas as consultas do web (risco alto de regressão). O log guarda o "túmulo" pelo tempo de retenção. |
| Idempotência | `sync_operations.op_id` (gerado no aparelho) + `INSERT … ON CONFLICT DO NOTHING` na mesma transação da escrita | Reenvio devolve o resultado guardado; envios simultâneos esperam o primeiro terminar. Mesmo `op_id` com conteúdo/usuário/organização diferente é recusado sem revelar dados. `uuid` do registro é único global; de outra organização → `invalid_id`. |
| Conflitos | Versão por registro (`base_version`). Divergiu → `conflict` com a cópia do servidor | Ninguém perde dado: o app mostra as duas versões e o usuário decide. |
| Resultado por operação | `applied`, `conflict`, `rejected`, `quarantined` (guardados) · `held`, `retry` (não guardados) | `held` = inadimplência/limite do plano (volta sozinho depois). `retry` = falha temporária. |
| Autorização offline | Documento assinado com **Ed25519** (`mobile_offline_grants`), validade por organização de 1 a 30 dias (`mobile_organization_settings.offline_days`, padrão 7) | Funciona sem internet e detecta adulteração local. Cada conexão renova o prazo. |
| Operação após perda de acesso | Feita **com autorização válida** na época → `quarantined` (revisão humana); feita **depois** do vencimento/sem autorização → `rejected` | Diferencia trabalho legítimo offline de uso indevido. Regras de relógio: margem de 10 min; data no futuro ou antes da emissão = recusada. |
| Login | Desafio próprio `purpose=mobile_login` reaproveitando o 2FA do web (e-mail e/ou autenticador). **Aparelho novo confirma por e-mail** (com SMTP) | O app guarda sessão longa e dados offline. Não interfere em login web em andamento. |
| Tokens | Access JWT 15 min (`typ=m_access`, `sub`=id, `did`=aparelho) + refresh opaco rotativo de 60 dias, guardado só como hash; reuso revoga a família; troca de senha/2FA invalida | Tokens do app e da API v1 não se misturam. |
| Cofre local | Chave de 32 bytes por aparelho+usuário, cifrada com AES-GCM no servidor, entregue só após login completo | Sair da conta não apaga pendências: o arquivo fica cifrado e só a mesma conta reabre. Revogar o aparelho destrói a chave (dados ilegíveis). |
| Migrations | **Alembic adotado de forma gradual**: só tabelas/colunas novas do app. O legado continua em `_sync_schema` | Sem remodelar o backend. Tabelas marcadas `info={"managed_by": "alembic"}` ficam fora do `create_all`. |
| Anexos | Novos no R2 (URL assinada de 5 min, presa a tipo e tamanho); antigos seguem no PostgreSQL | O servidor não trafega arquivos; nenhuma credencial no app. |

## Protocolo de sincronização

1. **Primeira carga:** `GET /sync/watermark` → guarda o cursor; `GET /sync/snapshot?entity=…&farm_ids=…&after=…` em páginas; depois segue do cursor guardado. (O watermark é lido antes: tudo que confirmar durante a carga vem no incremental; repetição é inofensiva porque o app aplica por versão.)
2. **Incremental:** `GET /sync/pull?cursor=w[.u.x.i]` → `items` (upsert/delete), `cursor`, `has_more`, `farm_ids`, `modules`, `read_only`. `reset: true` = cursor mais antigo que a retenção (padrão 120 dias) → refazer a carga.
3. **Escopo:** fazenda nova no `farm_ids` → snapshot só dela; fazenda que saiu → o app apaga localmente (menos pendências).
4. **Envio:** `POST /sync/push {ops:[…]}` (até 100). Cada op: `op_id`, `entity`, `action`, `record_uuid`, `base_version`, `payload`, `client_created_at`, `grant_id`.

### Adicionar um módulo novo

1. Migration Alembic: colunas `uuid/version/created_at/updated_at` + gatilhos (copiar o laço de `SYNCED_FARM_TABLES`).
2. Regras em `app/services/<modulo>.py` (usadas pelo web e pelo app).
3. Handler em `app/services/mobile/entities.py` e permissões em `scope.MOBILE_MODULES`.
4. Testes em `tests/mobile/` (PostgreSQL real).

## Segurança e isolamento

- Toda consulta filtra pelas fazendas da organização do usuário (`scope.farm_ids`); `uuid` de outra organização nunca é revelado.
- Plano e RBAC iguais ao web (`compute_entitlements`, `permission_codes_for_user`); exclusão exige `data.delete`.
- Auditoria: login, falhas de 2FA, reuso de refresh e revogação em `audit_logs`; alterações de dados pelo app entram na auditoria automática com `path=/api/m1/sync/push` e o aparelho no `user_agent`.
- Manutenção do sistema: em modo leitura, `/api/m1/auth/*` continua liberado; o resto devolve 503 em JSON (o app trata como "tentar depois").

## Cloudflare R2 — limites (proteção de custo)

| Variável | Padrão | Efeito |
|---|---|---|
| `MEDIA_UPLOADS_ENABLED` | `true` | Desliga todos os envios (arquivos ficam no aparelho). |
| `MEDIA_MAX_IMAGE_MB` / `MEDIA_MAX_FILE_MB` | 6 / 10 | Tamanho por arquivo. |
| `MEDIA_MAX_FILES_PER_RECORD` | 10 | Arquivos por registro. |
| `MEDIA_MAX_UPLOADS_PER_USER_DAY` | 300 | Envios por usuário em 24 h. |
| `MEDIA_ORG_MONTHLY_UPLOAD_MB` | 2048 | Volume enviado por organização no mês. |
| `MEDIA_ORG_STORAGE_MB` | 5120 | Espaço por organização. |
| `MEDIA_GLOBAL_STORAGE_MB` | 9216 | Teto do bucket (franquia gratuita do R2 é 10 GB). |

**Integridade:** a URL assinada inclui o tipo e o SHA-256 (`x-amz-checksum-sha256`); o próprio R2
recusa conteúdo diferente (400), outro tipo ou envio sem o cabeçalho (403). Na conclusão o servidor
confere tamanho e checksum com `HEAD` e apaga o objeto se não bater.

**Duplicidade:** o mesmo conteúdo (SHA-256 + tipo + tamanho) no mesmo registro reaproveita o anexo
existente; reenvio do mesmo `media_id` gera nova URL para a mesma chave. Tipo e tamanho são validados
antes de qualquer reaproveitamento.

**Limpeza (rotina a cada 6 h, carência de 24 h):** reservas não concluídas; anexos de registros
excluídos; objetos no bucket sem linha viva em `media_objects`. Exclusão pelo app: `DELETE /api/m1/media/{id}`.

Tipos aceitos: JPG, PNG, WEBP, HEIC, PDF. `MEDIA_KEY_PREFIX` (vazio em produção) isola os testes de integração.
Ambiente local: preencher `R2_*` no `.env` do backend (ver `.env.example`) com o bucket `sisfarm-media-dev`.

## Migrations: aplicar e reverter

- **Aplicar:** automático no arranque (`create_tables()` → `run_migrations()`, com `pg_advisory_lock`). Manual: `alembic upgrade head`.
- **Estratégia expandir → migrar → contrair:** a revisão `0001` só adiciona. O código anterior funciona com o esquema novo, então **reverter o deploy não exige reverter o banco**.
- **Reverter o banco (raro):** `alembic downgrade base` remove gatilhos e tabelas do app; as colunas novas de `rainfall_records` ficam (o modelo as usa) e só saem numa migration de contração futura.
- **Backfill:** `uuid` gerado com `gen_random_uuid()` antes dos gatilhos (sem eventos falsos); `version=1`; `updated_at=now()`.

## Operação

- Servidor local só com a API do app: `scripts/mobile_dev_server.py` (recusa banco remoto). Dados de teste: `scripts/mobile_dev_seed.py`.
- Testes em PostgreSQL real: `tests/mobile/` (usa `SISFARM_TEST_PG_URL`, padrão `postgresql+psycopg://localhost/sisfarm_test`; o esquema é recriado a cada execução — nunca aponte para banco com dados).
- Variáveis novas (todas com padrão seguro): `MOBILE_*`, `MEDIA_*`, `R2_*` — ver `.env.example`.
