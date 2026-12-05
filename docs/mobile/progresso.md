# SiSFarm Mobile — progresso e pendências

**Retomando o projeto? Comece por `docs/CONTINUIDADE.md`, no repositório do app (`~/Documents/sisfarm-mobile`).**

Atualizar a cada etapa. Branch do backend: `mobile/semana-1` (mesclada na `main` em `283a9fd` e publicada em 02/12/2026; novos merges só com autorização).

## Semana 1 — concluído (01/12/2026)

**Backend**
- API `/api/m1`: saúde, login com 2FA (e-mail/autenticador/recuperação), confirmação de aparelho novo, refresh rotativo, sair, `me`, aparelhos (listar/revogar), dados de referência (fazendas, talhões, safras), sincronização (watermark, snapshot, pull, push) e anexos (reservar, concluir, baixar).
- Alembic (revisão `0001`): tabelas do app, log `sync_changes` por gatilhos, colunas de sincronização e backfill em `rainfall_records`.
- Regras da chuva extraídas para `app/services/rainfall.py` e usadas pelo web (`/pluviometria` criar/editar). Diferença intencional: o web passa a recusar valores abaixo de 0,01 mm (antes aceitava e gravava 0,00) e a editar com data inválida mostra mensagem em vez de erro 500.
- R2: serviço com URL assinada, conferência de tamanho e sha256, cotas e limpeza periódica.
- Rotina de manutenção a cada 6 h (poda do log, reservas abandonadas, tokens vencidos).

**Testes**
- `tests/mobile/` (PostgreSQL 17 real): 41 testes — idempotência (inclusive 6 envios simultâneos do mesmo `op_id`), criação concorrente do mesmo registro, transação que confirma fora de ordem, isolamento entre organizações, conflitos, exclusões, gatilhos (SQL direto, `ON DELETE SET NULL`, bloqueio de `TRUNCATE` e de troca de `uuid`), troca de fazenda, inadimplência (retido sem perda), quarentena após perda de acesso, permissão de exclusão, plano sem módulo, poda do log, migration sobre banco antigo (downgrade/upgrade com backfill), login/2FA/TOTP, rotação e reuso de refresh, troca de senha, revogação de aparelho, cofre, autorização offline assinada, anexos (fluxo completo, arquivo corrompido, cotas, isolamento, R2 não configurado).
- Suíte completa do web: 1085 passaram; 1 falha **pré-existente na `main`** (`test_nfe_fiscal_notes.py::test_emission_cancellation_and_status_flow_in_test_environment`, falha igual sem estas mudanças).

**Ponta a ponta (emulador Android + `scripts/mobile_dev_server.py` + PostgreSQL local):** login, carga inicial, chuva registrada em modo avião e enviada sozinha ao voltar a internet (2 registros, `sync_operations` = `applied`), e registro criado no servidor chegando ao app.

## Integração real com o Cloudflare R2 (02/12/2026)

Validada no bucket `sisfarm-media-dev` (o de produção não foi acessado). Testes reais em
`tests/mobile/test_mobile_r2_integration.py` — só rodam com `SISFARM_R2_INTEGRATION=1`, recusam
outro bucket, usam o prefixo `itest/<uuid>/` e apagam tudo no fim (conferido: bucket vazio).

| Cenário | Resultado |
|---|---|
| Upload, download íntegro (SHA-256) e exclusão | ok — URL antiga devolve 404 após excluir |
| URL assinada de envio e de download vencidas | ok — 403; nova reserva gera URL nova |
| Conteúdo adulterado / outro tipo / sem checksum | ok — R2 recusa (400/403), nada gravado |
| Tamanho declarado diferente do real | ok — detectado na conclusão e objeto apagado |
| Tipo proibido e arquivo grande demais | ok — recusados antes da URL |
| Conexão interrompida no meio do envio | ok — nada fica no bucket; retomada conclui |
| Duplicidade (reenvio, mesmo conteúdo com outro id) | ok — 1 objeto, 1 linha |
| Isolamento entre organizações | ok — 404 para URL, conclusão e exclusão; id alheio recusado |
| Cotas: mensal, diária por usuário, teto global | ok — recusas com mensagem clara |
| Órfãos: reserva abandonada, anexo de registro excluído, objeto sem linha | ok — os 3 removidos |

Também validado pelo servidor local em execução (`scripts/mobile_dev_server.py`): login → registro →
foto de 200 KB no R2 → download íntegro → exclusão (404 depois). Nenhuma URL assinada ou credencial nos logs.

**Correção feita durante a validação:** o reaproveitamento por conteúdo devolvia a reserva existente
antes de validar tipo e tamanho; agora a validação vem primeiro e a duplicidade exige mesmo tipo e tamanho.

Comando: `SISFARM_R2_INTEGRATION=1 .venv/bin/python -m pytest tests/mobile` (51 testes, 8 deles no R2 real).

## Pendências e próximos passos

- [x] R2 dev configurado e validado (ver acima).
- [ ] Configurar CORS no bucket só se um dia o navegador (web) enviar direto ao R2; o app nativo não precisa.
- [ ] Antes de usar em produção: rodar os testes de integração uma vez contra um bucket de homologação, se houver.
- [ ] **Render (quando for publicar):** nenhuma variável nova é obrigatória. Opcional: `MOBILE_GRANT_SIGNING_KEY` (senão deriva do `SECRET_KEY`; trocar o `SECRET_KEY` invalida autorizações offline emitidas).
- [x] Fotos no app (02/12/2026): captura, compressão, cofre cifrado e envio ao R2 — validado no emulador com o bucket dev. Rota nova: `GET /api/m1/media?entity=&record_uuid=`.
- [x] Foto de perfil (04/12/2026): `GET/PUT/DELETE /api/m1/me/avatar` usam as colunas `users.avatar_*` do web (sem tabela nova); `/me` devolve `user.avatar` (marca do conteúdo) e `GET ?known=<marca>` responde 204 quando o aparelho já tem a foto. Limite de 2 MB, JPG/PNG/WebP.

- [x] Fazendas, safras e setores na referência do app (02/12/2026) — `app/services/mobile/reference.py`.
- [x] Pragas e doenças (02/12/2026): migração Alembic `0002` (uuid/versão/fazenda em `pest_incidents`,
  uuid em `pest_inspections` e `pest_rounds`, gatilhos de sincronização), entidades `pest_round`
  (envia/recebe), `pest_incident` (só recebe, com as 10 últimas inspeções) e `pest_observation`
  (só envia; o servidor aplica as regras e responde o foco). Regras de campo do web movidas para
  `app/services/pest_field.py` e usadas pelo web e pelo app. `PestIncident.farm_id` é preenchido
  pelo modelo (qualquer banco) e por gatilho no PostgreSQL. Testes: `tests/mobile/test_mobile_pests_pg.py`.
- [x] Irrigação (02/12/2026): migração `0003` (uuid/versão/fazenda em `irrigation_records`, gatilhos;
  função genérica `sisfarm_farm_from_plot`), entidade `irrigation` nos dois sentidos, regra do
  registro em `app/services/irrigation.py` (o web `/irrigacao` passou a usar a mesma regra, com as mesmas
  mensagens), lançamentos da fertirrigação só para consulta (gancho `locked_reason` no motor de
  sincronização), módulos `irrigation` e `agenda` no escopo e, na referência, a vazão dos setores e a
  fertirrigação programada (todas as atrasadas e próximos 7). Testes:
  `tests/mobile/test_mobile_irrigation_pg.py`.
- [ ] Pendências mantidas de Pragas: mostrar no web as fotos tiradas no app; ronda planejada no web
  (criar sem executar) para o app executar.
- [x] Hidrômetro com vários setores (02/12/2026): o total é dividido, não copiado — automática pela
  vazão (mesmo período) ou manual por setor; sem vazão em algum setor, só manual; soma exata (centésimos
  de litro, maior resto). Regra `distribute_meter` em `app/services/irrigation.py`, usada pela rota
  `/irrigacao` (formulário com "Automática, pela vazão" / "Informar cada talhão") e pela API (cada
  registro leva o grupo e o servidor refaz a divisão). Testes: `tests/test_irrigation_distribution.py`,
  `tests/test_climate_water_hub.py`, `tests/mobile/test_mobile_irrigation_pg.py`.
- [x] Adubação (02/12/2026): operações `fertilization_execution` (confirma agendamento com ajustes de
  campo via `conclude_fertilization_schedule`, que ganhou `commit=False`), `fertilization` (aplicação sem
  agendamento via `_save_fertilization`) e `fertilization_reschedule` (adiar); estoque insuficiente vira
  `OpHeld` (retida, nada gravado). Módulo `operations` no escopo. Referência com agenda (todas as atrasadas e +14 dias),
  saldo por insumo e fazenda (lotes válidos do catálogo da própria organização), catálogo e aplicações
  dos últimos 60 dias (`app/services/mobile/fertilization_reference.py`). Testes:
  `tests/mobile/test_mobile_fertilization_pg.py`.
- [ ] Observação: no banco **local** de desenvolvimento (criado pelos modelos), `input_catalog.item_type`
  e `category` não tinham o default que a produção tem (SQL legado); o `_sync_schema` falhava ao
  recriar o catálogo a partir das compras. Ajustado só no banco local (`DEFAULT 'insumo_agricola'` e
  `'Geral'`). Vale alinhar o modelo antes de usar `create_all` num banco novo.

**Homologação (antes da Google Play):** testes em aparelhos físicos (câmera, biometria real, sinal fraco),
testes ponta a ponta automatizados e as telas abaixo.

**Adiadas por decisão do Renan (02/12/2026) — obrigatórias antes da publicação na Google Play:**
- [ ] Tela no web para o administrador revisar operações em **quarentena** e configurar dias offline da organização.
- [ ] Tela no web "Aparelhos conectados" (revogar aparelho pelo web).
- [ ] Exclusão de conta pelo app e pelo web (exigência da Google Play).
- [x] Deploy em produção (02/12/2026): manual, pelo Renan, seguindo `docs/mobile/deploy-producao.md` (merge autorizado em 02/12/2026; acesso restrito por `MOBILE_ALLOWED_EMAILS`).

## Validação em produção (02/12/2026)

- [x] Verificação pública, sem login: `/health`, página inicial, login, estáticos e redirecionamento das páginas internas; `/api/m1`
  em `sisfarm.com.br` e `app.sisfarm.com.br` (mesma chave pública); 401 sem token e com token falso.
- [x] APK 0.1.0 instalado e testado com sucesso pelo Renan em smartphone e tablet Android, no ambiente de produção
  (relato geral). Ressalva: demora ao entrar com o PIN, corrigida no app 0.1.1.
- [ ] Confirmar item a item (o relato não detalhou): conta fora de `MOBILE_ALLOWED_EMAILS` recusada (403
  `app_not_enabled`) e foto no R2 de produção (enviar, ver e excluir).

## Próximos módulos — o que o backend precisa (levantado em 02/12/2026)

Cada um com migração Alembic quando sincronizar tabela, permissões em `MOBILE_MODULES` e testes em PostgreSQL real.

1. **Estoque** (`page.inputs`): **feito no ramo `mobile/semana-1` em 02/12/2026, sem merge nem deploy.** Sem migração.
   - Entidades `stock_use` e `stock_count` em `app/services/mobile/stock_entities.py`, com a regra do web (`register_uses` e
     `register_stock_inventory`, agora com `commit=False` para a sincronização). Referências `stock_items` e `stock_recent`.
   - Uso sem saldo fica retido. Contagem leva o saldo visto ao contar (`expected`): se mudou, recusa com `stock_changed` e
     nada é ajustado. O rascunho da contagem do app é do aparelho, não usa `stock_count_drafts` do web.
   - `sync.py`: recusa (`OpRejected`) durante a aplicação agora volta como recusa; antes virava nova tentativa sem fim. Vale
     também para a Adubação **já em produção**, que só recebe a correção no próximo deploy.
   - Testes: `tests/mobile/test_mobile_stock_pg.py`; suíte completa com 1144 passando (8 de R2 pulados por padrão).
2. **Máquinas e manutenções** (`page.assets`): **feito no ramo `mobile/semana-1` em 02/12/2026, sem merge nem deploy.**
   - Migração `0004` (só adiciona `uuid` com índice único em `equipment_maintenances`).
   - Entidades só de envio em `app/services/mobile/machine_entities.py`: `machine_fueling`, `machine_reading` e `maintenance`
     (`kind`: `defect`, `done`, `postpone`). Referências `machines`, `maintenances`, `machine_history` e `machine_stock`, sem custos.
   - Regras saídas das rotas do web para os serviços, com o mesmo comportamento: `register_meter_reading`,
     `create_next_from_plan`, `sync_asset_status`, `reschedule`.
   - Pelo app, a leitura é conferida pela data (entre a anterior e a seguinte), porque os registros chegam fora de ordem.
   - Sem saldo, abastecimento e conclusão ficam retidos no aparelho; nada é gravado.
   - Testes: `tests/mobile/test_mobile_machines_pg.py`; suíte completa com 1158 passando (8 de R2 pulados por padrão).
   - **Falha que já existia no web, não alterada:** em plano só por horas/km (sem intervalo em dias), ao concluir, a próxima
     nasce com a data de hoje (ou a data antiga do plano) e no dia seguinte aparece como atrasada, mesmo longe das horas
     (`create_next_from_plan`). Correção sugerida: sem intervalo em dias, deixar `next_due_date` vazio. Aguarda decisão.
3. **Colheita** (`page.production`): **feita no ramo `mobile/semana-1` em 03/12/2026, sem merge nem deploy.**
   - Migração `0005` (só adiciona `uuid` com índice único em `harvest_records`).
   - Entidade só de envio `harvest` em `app/services/mobile/harvest_entities.py`; referências `harvest_plots`,
     `harvest_yields` e `harvest_recent`, sem preços nem vendas.
   - `lot_measure` saiu da rota para `harvest_lots.py`, com o mesmo comportamento; `create_harvest` aceita `commit=False`.
   - Safra: a que cobre a data e inclui o setor. Sem ela, o registro fica retido no aparelho (código `season`).
   - Código do lote criado no servidor (regra do web), ou o que a pessoa digitar.
   - Testes: `tests/mobile/test_mobile_harvest_pg.py`; suíte completa com 1173 passando (8 de R2 pulados por padrão).

## Preparado para o próximo deploy (nada disso está em produção)

- Módulos Estoque, Máquinas e Colheita na API; migrações `0004` e `0005` (só adicionam).
- Correção de `sync.py`: recusa durante a aplicação volta como recusa, e não como nova tentativa sem fim. Afeta a Adubação
  que já está em produção.
- Depois do deploy, o app precisa de um **novo APK** para mostrar os módulos. O acesso ao módulo aparece quando a
  autorização renova (minutos, com internet).
- Vencimento por horas ou km corrigido no web e na API (aprovado em 03/12/2026): plano só por uso não cria data de vencimento;
  a revisão vence pela leitura no quadro, no calendário, no sino e no app. Concluída sem leitura, conta da última conhecida.
  O formulário do plano aceita ficar sem data quando há uso previsto. Planos que **já** estão com a data errada em produção não
  são alterados: corrigem-se ao concluir a revisão ou apagando a data no plano.

## Avaliação antes do próximo merge (03/12/2026) — correções aprovadas

- [x] App: fila que esperava até 15 min. Registro novo, botão e volta da internet tentam na hora; o resto acorda no horário marcado.
- [x] App: o envio vem antes da referência (que ganhou 60 s). Operação aceita fica `accepted` até a referência trazer o efeito, para
  não sumir da tela nem contar duas vezes.
- [x] Estoque: trava única `app/services/stock_lock.py` em todas as baixas, devoluções, contagem e correção de compra. Antes, 10
  baixas simultâneas de 10 kg deixavam 240 kg em vez de 150 (reproduzido). Quem mexer em saldo passa por `lock_stock`.
- [x] Colheita: código do lote por organização, a partir do maior usado, com trava (`next_lot_code`). Códigos antigos não mudam.
- [x] Ronda de pragas: avançar e conferir esperam a foto ficar pronta (testado no emulador; a foto chegou ao foco).
- [x] Máquinas: a ficha lista as leituras avulsas e permite corrigir ou excluir, com o efeito nas revisões; valor antigo e motivo vão
  para a auditoria (`equipment.meter_reading.*`). Abastecimento pelo tanque já se desfaz em Movimentações.
- [ ] Abastecimento **do posto** não tem como corrigir nem excluir no web (não gera movimentação de estoque); a leitura dele também fica.
- [x] Fotos do app no web: `<sf-field-photos>` (manutenção, foco de praga, lote e chuva), `app/services/field_photos.py`. Só consulta.
- [x] `main` trazida para o ramo (financiamentos e landing): 1207 testes passando, 8 do R2 pulados por padrão.
- [ ] `test_nfe_conformity_suite` falhou 1 vez na suíte completa e não se repetiu (outra suíte completa e 150 repetições isoladas). Causa desconhecida.

**Depois do deploy, antes de ampliar o acesso:** tela de quarentena (hoje a operação fica guardada sem forma de aplicar), aparelhos
conectados, `min_app_version` ignorado pelo app, cópia de segurança da chave de assinatura do APK (`~/.sisfarm-android`).

**Merge autorizado e feito em 03/12/2026:** `main` em `d516a26` (inclui a landing nova, sem alteração nossa). 1207 testes passando.
Backup e deploy manual confirmados pelo Renan em 03/12/2026. Conferido em produção sem login: páginas, API (401) e arquivos
estáticos iguais ao commit; migrações 0004 e 0005 só inferidas pela partida do servidor. APK 0.2.0 gerado (`docs/PROGRESSO.md` do app);
falta o Renan validar nos aparelhos. Auto-Deploy do Render desligado. Roteiro de testes:
`docs/mobile/roteiro-testes-0.2.0.md`. Depois da validação em produção: remodelagem visual completa do app (animações, transições,
gestos e microinterações inspiradas na Apple).

## Falhas do teste em produção do 0.2.0 (03/12/2026) — corrigidas no ramo, sem deploy

- **BUG-001:** a referência manda as safras com os setores (`plot_ids`) para todos; detalhes só com a unidade produtiva. O app oferece só os setores da safra.
- **BUG-002:** `pest_round` aceita `delete` sem a permissão de excluir dados (`delete_needs_permission = False`), só se a ronda não foi concluída
  nem registrou ocorrências (`delete_blocked`, checado antes da versão). Ocorrências nunca são tocadas.
- **BUG-004:** `serialize_schedule_for_client` traz `applied_items` (da aplicação vinculada) e `quantity_changed`; a página Agendamentos mostra
  aplicado e planejado. O agendamento continua guardando o planejado; estoque e aplicação já usavam o realizado.
- **BUG-005:** `_season_for` — se a safra ativa (a do aparelho, `season_id`, ou a do usuário no web) é da fazenda e cobre a data, só ela vale;
  setor fora dela fica retido (`season`) com o nome da safra.
- **BUG-003** era do app (fila do `syncNow`); a API não mudou.

## Setores com contorno no mapa (04/12/2026) — pronto no ramo, sem merge nem deploy

- **Entidade `plot` no envio** (`app/services/mobile/plot_entities.py`): `kind: create` (nome, contorno, cor, variedade, ano de plantio,
  plantas, safra) e `kind: redraw` (troca o contorno). Exige a permissão de alterar a unidade produtiva (`productive_unit`).
  Recusas com mensagem pronta para o usuário: `name_taken`, `invalid_boundary`, `area_over_farm`, `outside_farm`, `invalid_id`, `forbidden`.
- **Regras compartilhadas** em `app/services/plots.py` (nome repetido, limpeza e validação do contorno, entrada na safra); o web passou
  a chamar o mesmo serviço, sem mudar de comportamento. A área e o centro são calculados no servidor, com a conta que o web já usava.
- **`plots.uuid`** (migração Alembic `0006`): identifica o setor criado no aparelho e torna o reenvio seguro (não duplica).
- **Referência:** setores e fazendas levam `boundary_geojson`; setores levam `uuid` (só com acesso completo à unidade produtiva).
- **Plantas:** o app pode mandar sem valor; grava 0, como o web já aceitava.
- **Não gera** a imagem de satélite do setor na sincronização.
- Testes: `tests/mobile/test_mobile_plots_pg.py` (criar com contorno, redesenhar, nome repetido, sem permissão, reenvio duplicado,
  contornos inválidos). Conferido também com o app no emulador e no `/mapa` do web local.
- **Deploy:** roda a migração `0006` (coluna nova com valor padrão; sem `TRUNCATE`). O APK 0.3.0 só cadastra setores depois dele.
- **Teste instável fora do escopo:** `tests/test_finance_report_pdf.py::test_rotas_de_pdf_do_financeiro_usam_o_novo_padrao` falhou em
  04/12/2026 às 00h50 (não acha "1/2" no PDF de contas a pagar) e falha igual no commit anterior ao dos setores; em 03/12 passava.
  Depende da data do dia. Não foi alterado aqui: é do financeiro do web.

## Pulverização e rondas pedidas (04/12/2026) — pronto no ramo, sem merge nem deploy

- **Regra única** em `app/services/agricultural_operations.py`: tipos de operação, `create_operations` (um registro por setor, calda,
  horas e produto rateados pela área; realizada baixa o estoque por lote) e `conclude_operation` (planejada → realizada com o que foi
  aplicado de verdade). O web (`/operacoes`) passou a chamar o mesmo serviço. Correção: planejada com um produto agora guarda o programado.
  Concluir no web com estoque insuficiente mostra a mensagem em vez de erro.
- **Referência** (`app/services/mobile/spray_entities.py`, só com acesso a Pragas): `spray_schedule` (planejadas até 14 dias à frente,
  atrasadas incluídas), `spray_recent` (últimos 60 dias), `spray_withholding` (setor em carência, de `active_withdrawals_by_plot`) e
  `spray_withdrawal_hints` (carência usada por produto no último ano). `input_stock` também vai para quem tem Pragas.
- **Envio:** `spray_execution` (confirma a planejada; recusa `gone`/`done`) e `spray` (feita no campo, vários setores, praga exige alvo,
  carência obrigatória 0–365). Estoque insuficiente fica retido (`stock`). Foco vinculado passa a "em tratamento".
- **Rondas pedidas:** já vinham como `pest_round` planejada; o app agora as mostra à parte e, ao começar, envia "em andamento" com a data do dia.
- Testes: `tests/mobile/test_mobile_spray_pg.py` (5). Suíte completa: 1265 passam; só a falha antiga do PDF financeiro.
- **Deploy:** sem migração (usa colunas existentes de `agricultural_operations`).

## Preparação da Google Play (05/12/2026, ramo `mobile/semana-1`, sem deploy)

- **Exclusão de conta:** `/excluir-conta` (pública; com login recebe o pedido), `app/services/account_deletion.py`,
  modelo `AccountDeletionRequest` (`create_all`, tabela do web). Avisa a equipe (`SUPPORT_EMAIL`) e o usuário. Prazo 15 dias.
  Conclusão do pedido é manual pela equipe (ainda sem tela no admin).
- **Política de privacidade:** seção do app e link para a exclusão; data 05/12/2026 (`_LEGAL_UPDATED_ON`).
- **Conta de demonstração:** `MOBILE_REVIEW_EMAILS` + organização `demonstracao-google-play` (`is_review_account`).
  Script `scripts/conta_demo_play.py`. Testes: `tests/mobile/test_mobile_review_account_pg.py`, `tests/test_account_deletion.py`.
- **Deploy:** sem migração Alembic; a tabela nova sai pelo `create_all`. Variável nova opcional `MOBILE_REVIEW_EMAILS`.
