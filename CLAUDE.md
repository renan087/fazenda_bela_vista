# SiSFarm — guia para agentes

> **IDIOMA: SOMENTE PORTUGUÊS (pt-BR).** Toda mensagem ao usuário é em português, sempre, do começo ao fim de cada resposta — inclusive depois de resumo da conversa, em trabalhos longos, relatórios, perguntas, botões e pedidos de aprovação. Nunca escrever em inglês. Conferir antes de enviar.

ERP agrícola para fazendas de café (pt-BR). Usuários: produtores e equipe de campo — linguagem simples, sem jargão técnico.

## Stack e estrutura
- FastAPI + Jinja2 + SQLAlchemy (PostgreSQL; SQLite nos testes). Tabelas novas via `Base.metadata.create_all` (sem migrations).
- Frontend: templates Jinja, Tailwind via CDN + `app/static/css/styles.css`, JS vanilla por página em `app/static/js/`. Leaflet/Google Maps no mapa.
- `app/web/routes.py`: rotas HTML (arquivo grande — use `grep -n`, nunca leia inteiro). Helpers internos com prefixo `_`.
- `app/services/`: regras de negócio. `app/models/`, `app/repositories/`, `app/templates/` (`base.html` = layout, menu e cabeçalho).
- Deploy no Render (`render.yaml`); variáveis de ambiente no painel do Render.

## Fluxo de trabalho
- **Idioma: conversar sempre em português (pt-BR)** com o usuário — respostas, relatórios, tabelas, perguntas, botões, resumos e pedidos de aprovação. Nunca em inglês, nem em sessões continuadas, resumidas ou abertas a partir de outra.
- Commits direto na `main`, sem PR. Ao terminar uma implementação com testes passando: commit (mensagem em pt-BR) + push sem perguntar. Design só no canvas não gera commit.
- Testes: `source .venv/bin/activate && python -m pytest -q` (todos devem passar). JS sem node: `jsc` para checar sintaxe.
- Ajustes pequenos só de visual (CSS, textos, JS de tela): rodar só os testes do módulo (ex.: `tests/test_team_labor.py`) e, se mudou cor, o do tema escuro; pode commitar assim. A suíte inteira fica para o fim de um conjunto de mudanças ou quando mexer em regra, rota, modelo ou permissão.
- Economizar tokens: ler só trechos (`sed -n`, `grep`), editar com scripts/Edit, evitar reler arquivos.
- Mudanças de visual: primeiro desenho no canvas de design para aprovação (https://claude.ai/artifact/CjGQw3EFiVjGxnwSih7u3a), depois implementar.
- Não alterar o menu lateral sem pedido explícito. Não criar mecanismos novos quando o pedido é só de visual; itens futuros aparecem desativados com selo “Em breve”.
- Prévia local: renderizar o template em `.claude/preview/` (servir com `python3 -m http.server`) e apagar a pasta antes do commit.

## Identidade visual
- Fonte Inter. Cores: tinta `#16201A`, texto secundário `#5B6660`/`#7A857E`, linhas `#E3E8E2`/`#EEF1ED`, fundo da página `#F3F5F2`, superfície `#FFFFFF`, suave `#F6F8F5`.
- Verde da marca `#446A36` (hover `#3A5C2E`, escuro `#294127`, claro `#EEF3EB`, destaque `#9BCB6B`). Menu lateral escuro `#0F1513`.
- Estados: alerta/pendente âmbar `#D18A00` (fundo `#FFF6E5`), erro `#B42318` (fundo `#FDECEA`), sucesso `#1F7A3A` (fundo `#E6F4E2`), informação/chuva azul `#1F5FA8` (fundo `#E8F1FB`).
- Cartões brancos, borda 1px `#E3E8E2`, raio 16–18px, sombra só em painéis flutuantes. Botões 36–44px de altura, raio 10–12px; primário verde, secundário branco com borda.
- Checkbox padrão do SiSFarm: o da listagem de Agendamentos (`.dt-chk` + `input.dt-check` em `styles.css`; quadrado 22px, raio 7px, borda `#C9D2C6`, marcado verde `#446A36` com ✓ animado, área de toque 44px). Usar em toda lista com seleção.
- Tokens `.sf-page` (`--sf-*`) e classes `sf-btn`, `sf-page-header` em `styles.css`. Cada página nova usa prefixo próprio de classes (ex.: `db-`, `fm-`, `as-`, `hd-`, `pzw-`).
- Ao mudar `styles.css` ou um JS, incrementar o `?v=` correspondente no template.
- Modo escuro (todas as páginas logadas; chave no menu do perfil): `app/static/css/dark.css` é gerado por `python scripts/gerar_tema_escuro.py` a partir dos CSS e dos `<style>` dos templates — rodar sempre que mudar cores e subir o `?v=` do dark.css no `base.html` (há teste que compara). Cores fixas em JS/`style=""` precisam de versão escura à mão; `.no-dark` deixa um elemento de fora.

## UX e responsividade
- Mobile-first: quebras em 639px (celular), 1023px (tablet), 1400px+ (desktop largo). Sem rolagem horizontal; alvos de toque ≥ 44px; painéis viram gaveta inferior no celular.
- Nada é registrado sem confirmação do usuário (rascunho → conferir → confirmar). Mostrar impacto (ex.: estoque antes → depois).
- Menus suspensos (três pontinhos, “Mais ações”) e popovers sempre fecham ao clicar fora deles (e com Esc).
- Estados vazios com mensagem útil; erros em linguagem clara com o próximo passo. Respeitar `prefers-reduced-motion`.
- Acessibilidade: `aria-label` em botões só com ícone, foco visível, contraste adequado.

## NF-e
- Página `/notas-fiscais` (lista, detalhe, emissão em 3 etapas) e Configurações fiscais (`/producao/nfe/configuracao`): produto fiscal e operação fiscal são cadastros separados (`app/services/nfe_fiscal_setup.py`); situação de cada nota em `app/services/nfe_notes.py`.
- Sem validação de contador: o usuário ativa a operação marcando que conferiu os dados e assume a responsabilidade. Emissão e cancelamento só simulados no ambiente de teste; não habilitar transmissão real sem pedido.
- DANFE (`nfe_danfe_preview.py`) no padrão retrato; nunca usar o logo do SiSFarm — só o logotipo enviado pelo produtor.

## Leitura de documentos em PDF
- Ler CCIR, certidão do ITR e os próximos documentos sempre por `app/services/document_reader.py` (local, sem IA): `read_document(pdf)`; documento novo = um `@reader(...)` lá + teste em `tests/test_document_reader.py`. Vale o título que aparece primeiro no texto (escritura cita CCIR e certidões no meio). Já lê: imóvel (CCIR, CND do ITR, DITR, CAR, matrícula, escritura, contrato, ART/TRT, SIGEF, licença, outorga) e cliente (CND conjunta, IBAMA, CAF, CNH, CIN, RG, cartão CNPJ, comprovante do CPF, conta de luz/água, certidão civil). O que foi lido só preenche campos; quem confirma é a pessoa.
- Inteiro teor detalhado (atos R/AV, ônus e baixas, confrontações): `app/services/certidao_reader.py`. PDF com texto: regras locais e Haiku só no trecho que faltar, com dados pessoais mascarados. PDF imagem (escaneado) ou foto: a Haiku transcreve as páginas pela imagem (decisão do usuário de 16/12; não dá para mascarar antes de ler) e as mesmas regras interpretam; sem a IA, OCR da máquina (Tesseract; no Mac, `ocr_macos.py`). Situações de treino com o esperado: atos e ônus em `tests/certidoes_treino.py`, abertura (área em tarefas/alqueires/por extenso, nome, município, CCIR, confrontações) em `tests/aberturas_treino.py`, confrontações do memorial georreferenciado em `tests/confrontacoes_treino.py`; erro novo achado numa certidão real vira caso fictício lá. Dados públicos do laudo (IBGE, coordenada, rota): `app/services/area_public_data.py`.

## Scanner de documentos (SiSFarm e SiSGeo)
- O servidor não enxerga o scanner: o agente local `scanner_agent/` (Windows e Mac; ver o README dele) acha o aparelho (TWAIN/WIA, ICA/SANE, eSCL na rede, lista de USB) e a página manda as páginas para `/api/scanner` (`app/routers/scanner.py`) com a sessão do usuário.
- Catálogo de marcas/modelos em `app/data/scanners.json` (protocolos e página oficial do driver por sistema; drivers não ficam no nosso servidor). Reconhecimento em `app/services/scanner_catalog.py`; não achou nenhum que escaneie → lista para escolher.
- Drivers: **não guardamos nem repassamos driver** (decisão de 18/12/2026). `/api/scanner/drivers/{modelo}` dá só o site oficial, se ele responde e o passo a passo (`app/services/scanner_drivers.py`); a pessoa baixa e o agente (`scanner_agent/drivers.py`, rota `POST /driver`) confere se o instalador é assinado pelo fabricante da marca (`driver_signers` no catálogo) antes de abrir.
- Páginas → PDF (sem recomprimir JPEG, tira verso em branco) → `read_text` do `document_reader` → rascunho; só grava ao confirmar (`app/services/scanner_scans.py`, tabela `scanner_scans`).

## SiSGeo (análise de área)
- Arquitetura, resultados, custos, deploy e rollback: `docs/sisgeo/motor6.md`. Motor padrão por `SISGEO_DEFAULT_ENGINE`; liberação aos clientes por `SISGEO_RELEASE`.
- Os motores 5 e 6 rodam só no executor (`sisgeo_worker/`), nunca no servidor Web para clientes. Haiku é a única IA. Resultado é sempre estimativa, confirmada pelo usuário.
- Imóveis de referência e experimentos ficam só em `work/sisgeo-teste/` (fora do GitHub, que é público).

## App mobile (SiSFarm Mobile)
- App em repositório próprio (`renan087/sisfarm-mobile`, Expo). Aqui fica a API `/api/m1` (`app/api/mobile/`, `app/services/mobile/`). Arquitetura, decisões e pendências: `docs/mobile/arquitetura.md` e `docs/mobile/progresso.md`.
- Tabelas/colunas novas do app vão por **Alembic** (`migrations/`, tabelas com `info={"managed_by": "alembic"}`); o legado segue em `_sync_schema`. Tabela sincronizada ganha gatilhos de `sync_changes` — nunca usar `TRUNCATE` nela.
- Regra de negócio usada pelo web e pelo app fica em `app/services/<modulo>.py` (ex.: `rainfall.py`), nunca só na rota.
- Testes do app usam PostgreSQL real (`tests/mobile/`, banco `sisfarm_test` local); sem Postgres eles são pulados.

## Assistente Pezinho (IA)
- Agente em `app/services/stock_assistant.py` (formato chat.completions). Provedor por env: `ASSISTANT_PROVIDER=anthropic|openai`; Anthropic via `app/services/anthropic_adapter.py` (`ANTHROPIC_API_KEY`, `ANTHROPIC_ASSISTANT_MODEL`, padrão `claude-opus-5-5`, `ANTHROPIC_ASSISTANT_EFFORT`). Transcrição de áudio e recomendação de adubação seguem na OpenAI.
- Mascote: desenho e animações em `app/services/mascot.py`; regerar os SVGs com `python -m app.services.mascot` (há teste que compara). Widget do canto: `partials/pezinho.html` + `static/js/pezinho.js`; estados: acenando, pronto, falando, pensando, alerta (bate na tela), comemorando, dormindo, zangado e espiando (escondido).
