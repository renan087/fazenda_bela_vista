# SiSGeo em produção

Decisão de 12/12/2026: encerrar a fase experimental e liberar o SiSGeo aos clientes com o motor 6 como padrão e os motores 5, 4 e 1 como reserva.

## Como funciona

1. O cliente informa o perímetro. O mapa de uso do solo, o relevo, o solo e o clima são consultas leves, feitas pelo servidor Web.
2. A revisão da imagem entra na fila do PostgreSQL (`app/services/sisgeo_jobs.py`) e roda no Render Workflows (`sisgeo_worker/`). O executor não tem
   banco, sessão nem segredos do site.
3. O motor 6 (`area_check._check_v6` e `area_model.py`) lê o perímetro, aponta o que discorda do mapa de base e devolve sugestões.
4. Só a suspeita de café ou pomar sem certeza vira dúvida. A imagem de 2 m do CBERS-4A procura fileiras, e o Haiku olha no máximo 3 recortes.
5. Nada muda no mapa sem o usuário marcar e confirmar: manchas pequenas e bordas também viram itens marcáveis (`_fine_suggestions`), e dúvida não
   muda nada. Todo resultado é apresentado como estimativa.

O laudo em PDF entra numa fila (`app/services/area_report_jobs.py`, tabela `area_report_jobs`): o pedido responde na hora com a posição e o
tempo estimado, e a fila monta um laudo por vez (`SISGEO_LAUDO_PARALELOS`, padrão 1) em outro processo (`python -m sisgeo_worker.laudo`), sem
banco nem segredos, que sai ao terminar e devolve a memória (~55 MB por laudo). O número é reservado ao começar a montar; o processo que cai tem
uma nova tentativa sozinha, depois a tela oferece "Tentar de novo" com os mesmos dados e o mesmo número. Cancelar só vale antes de começar. Os
dados e o PDF do pedido somem um dia depois; o laudo salvo continua em Laudos.

Laudo grande vai ao Render Workflows (tarefa `laudo` do `sisgeo-worker`), só com `SISGEO_LAUDO_WORKFLOW=1`, `RENDER_API_KEY` e o R2
configurados. Grande = imóvel acima de `SISGEO_LAUDO_GRANDE_HA` (2.000 ha) ou mais de `SISGEO_LAUDO_GRANDE_FILA` (10) laudos
esperando; até `SISGEO_LAUDO_WORKFLOW_MAX` (3) ao mesmo tempo lá. Como o Workflow aceita só 4 MB por tarefa, a entrada e o PDF
passam pelo R2 em `sisgeo/laudos-temp/`, por endereços que valem 30 minutos, e são apagados ao terminar. Se o Workflow falhar,
a nova tentativa é feita no próprio serviço. Custo medido por laudo (Flex): menos de US$ 0,001; fica em `area_report_jobs.cost_usd`.

| Parte | Fonte | Licença | Precisa do Earth Engine? |
|---|---|---|---|
| Leitura do motor 6 | AlphaEarth, arquivo público do Google | CC BY 4.0 | Não |
| Altura do dossel (10 m `mean` e `p95`) | Meta e WRI Global Canopy Height v2 (AWS Open Data) | CC BY 4.0 | Não |
| Série recente 2026 (óptico + radar) | Sentinel-2 L2A (AWS) + Sentinel-1 RTC (Planetary Computer) | CC BY 4.0 | Não |
| Mapa de base | MapBiomas | CC BY 4.0 | Sim (só leitura de pixels) |
| Mapa de base reserva | ESA WorldCover | CC BY 4.0 | Não |
| Visão de 2 m | CBERS-4A, INPE | CC BY 4.0 | Não |
| Motores 5, 4, 3 e 2 | Sentinel e outros | conforme a fonte | Sim (cálculo pesado) |

Reservas automáticas: 6 → 5 → 4 → 1. Sem credencial do Earth Engine, o motor 6 usa o WorldCover e não há motor anterior para chamar: a tela pede
para tentar de novo. No servidor Web roda no máximo o motor 4, um por vez, e só quando a fila está desligada ou falhou.

## O modelo próprio

- Arquivo `app/data/sisgeo_modelo.npz` (175 KB, só `numpy`): média de regressão logística, 5 redes pequenas e um núcleo RBF com 900 centros.
- Entrada: os 64 números do AlphaEarth por pixel de 10 m, média dos dois anos mais recentes. Saída: 8 classes com probabilidade.
- Treino: 6.073 pontos públicos do MapBiomas, interpretados por pessoas. Nenhum dado de cliente entra no treino.
- `app/data/alphaearth_brasil.json.gz` é a lista dos arquivos do Brasil (2023 a 2025).
- A leitura é segura quando a probabilidade é de pelo menos 50% e os dois anos concordam. Lavoura perene, silvicultura e campo nativo exigem 75%.

## Resultados (12/12/2026)

Acerto em três classes (lavoura, pastagem e vegetação nativa):

| Medição | Acerto |
|---|---|
| Modelo nos pontos nacionais, com regiões separadas do treino | 86,4% |
| Modelo nos pontos nacionais, nos 60% de maior certeza | 97,3% |
| Modelo sozinho, pixel a pixel, em 12 imóveis de referência | 79,9% |
| **Mapa final do motor 6, 12 imóveis, todas as sugestões aceitas** | **76,9%** |
| Mapa final do motor 4, 12 imóveis | 74,2% |
| MapBiomas, 12 imóveis | 73,5% |

A meta de 90% geral e 85% por classe **não foi atingida**. Os 12 imóveis ajudaram no desenvolvimento, portanto não servem como prova final.
Os mapas finais foram remontados no computador, sem a visão de 2 m nem a IA. O número de 80,7% do motor 5, em relatórios anteriores, mede a leitura
dele por pixel, e não o mapa final: não compare com os 76,9%.

Tempo e consumo, medidos em um Mac, sem a IA:

| Área | Motor | Tempo | CPU | Memória | Earth Engine |
|---|---|---|---|---|---|
| 600 ha | 6 | 28 s | 12,6 s | 773 MB | 0 no cálculo |
| 600 ha | 5 | 68 s | – | – | 641 EECU·s |
| 4.000 ha | 6, sem Earth Engine | 211 a 220 s | 57 a 66 s | até 1.013 MB | 0 |

Custo estimado por análise, com os preços do Render Workflows Flex (US$ 0,20 por CPU-hora e US$ 0,05 por GB-hora): cerca de US$ 0,001 em 600 ha e
US$ 0,007 em 4.000 ha, mais frações de centavo do Haiku. O motor 5, se o Earth Engine for cobrado a US$ 0,40 por EECU-hora, custa de US$ 0,05 a US$ 0,14
só no satélite (429 a 1.297 EECU·s nas cinco áreas medidas). Os tempos do motor 6 são de um Mac: confirme no Render.

## O que aprendemos, para o futuro

- **Café e pomar são o ponto fraco.** O modelo encontra com segurança só de 22% a 34% das lavouras perenes. As fileiras na imagem de 2 m ajudam: 98% dos
  pixels aceitos por elas estavam certos.
- **Exigir a confirmação do Dynamic World** deixava o mapa final quase igual ao MapBiomas. Por isso a leitura segura do motor 6 vira sugestão direto.
- **Treinar com rótulo tirado de mapa piorou muito.** Só pontos conferidos por pessoas valem como treino.
- **Modelo maior não ajudou.** O conjunto pesado do experimento empatou com a versão leve (80,8% e 80,9%).
- **O que mais deve render:** rótulos novos conferidos em campo, sobretudo café, citros e pasto degradado, e 30 a 40 imóveis novos só para validação.
- As correções feitas pelos usuários são boas candidatas a treino. Antes de usar, é preciso informar e obter a concordância deles.

Os experimentos completos (código, dados e relatório) ficam fora do GitHub, porque têm a localização de imóveis reais: `work/sisgeo-teste/experimental/`.
O que gerou a versão de produção está em `codigo/producao-motor6/`.

### Refazer o modelo e o índice

1. Em `work/sisgeo-teste/experimental/codigo/producao-motor6/`, `final.py` compara os modelos e `exporta.py` grava `sisgeo_modelo.npz`.
   Precisa de `scikit-learn`, que não faz parte do sistema.
2. Quando sair um ano novo do AlphaEarth, baixe o índice público (`aef_index.csv`) e rode `indice.py` com o ano incluído.
3. Suba `MODEL_VERSION` em `area_model.py`, rode `tests/test_sisgeo_motor6.py` e refaça a medição dos imóveis.

## Mata ou pasto (Haiku, 15/12/2026)

Na Caatinga o MapBiomas chama de pasto muita mata em pé, e o modelo vê a mata com pouca certeza (caso de Malhada-BA). Por isso,
antes de cruzar com o MapBiomas, o motor 6 manda à Haiku as manchas em que o MapBiomas diz pasto ou mosaico e o modelo dá
pelo menos 10% de chance de vegetação nativa (`app/services/area_native_check.py`). Só vale quando o centro do imóvel está
na Caatinga (IBGE 1:250 mil): em Três Lagoas (Cerrado) a mesma regra trocou pasto com árvores espalhadas por mata.

- manchas divididas em blocos de até 600 m, no máximo 30 por análise, cada uma com pelo menos 0,4 ha;
- 5 pontos espalhados por mancha empacotados numa única prancha multi-ponto (`P1..P5`: foto de alta resolução Esri de 400 m +
  Sentinel-2 do último ano nas águas e na seca de 1,5 km, baixados em paralelo com cache de tiles e Prompt Caching);
- a mancha precisa de ao menos 3 dos 5 pontos dizendo "nativa" com confiança de 70% ou mais; em votação parcial, a fronteira
  combina proximidade espacial e afinidade de probabilidade `veg` de 10 m (evitando cortes retos de Voronoi). Sem maioria, fica o que o motor dizia;
- buraco de pasto de até 1 ha cercado de mata (conferindo também o lado externo da divisa para não converter ponta de pasto vizinho) vira mata. Nada é pedido ao cliente.

Conferido contra o desenho do usuário: Malhada 201,1 de 206,55 ha de mata (97%), com 1,4 ha de pasto marcado como mata;
um imóvel vizinho de pasto arborizado (804 ha) com 96% da mata achada e 0,4 ha de pasto marcado como mata. Custo: até
30 pranchas (150 pontos), menos de US\$ 0,015 por análise, somado em `vision_ai.total_cost_usd`. Desliga com `sem_ia` ou sem a chave da
Anthropic. O resumo de cada análise fica em `mata_ia`.

## Quem pode usar

Com `SISGEO_RELEASE=todos`, valem três travas, nesta ordem:

1. **Plano:** módulo “SiSGeo (análise de área)” em Planos. Planos gravados antes dele já vêm com o módulo marcado; para tirar, desmarque e salve.
2. **Página do usuário:** “SiSGeo” em Usuários. Administradores e quem edita Fazendas pelos papéis antigos já têm acesso; quem tem o acesso
   ajustado página por página precisa ser liberado pelo administrador da conta. Só ver não permite analisar.
3. **Cotas:** da conta, do usuário e do sistema.

Cada pessoa vê as próprias análises; imóveis e laudos ficam separados por conta e por quem criou.

**Só para alguns clientes:** em Acessos (`/sisgeo/acessos`), “Clientes do SiSFarm” libera o SiSGeo para uma conta, mesmo com
`SISGEO_RELEASE=admin` ou com um plano sem o módulo (tabela `sisgeo_releases`, regra em `app/services/sisgeo_accounts.py`). O plano e a
cobrança não mudam, as travas 2 e 3 continuam valendo e dá para encerrar quando quiser.

## Controle de custo

| Variável (Web) | Padrão | O que limita |
|---|---|---|
| `SISGEO_JOBS_MONTHLY_USD` | 5 | Gasto estimado do mês no sistema todo |
| `SISGEO_JOBS_MONTHLY_LIMIT` | 0 (sem limite) | Análises do mês no sistema todo |
| `SISGEO_JOB_MAX_USD` | 0.15 | Teto por análise: encurta o tempo e impede novas tentativas |
| `SISGEO_ORG_MONTHLY_LIMIT` | 30 | Análises por conta; o campo do plano tem preferência |
| `SISGEO_USER_MONTHLY_LIMIT` | 20 | Análises por usuário |
| `SISGEO_ORG_MONTHLY_QUERIES` | 400 | Consultas leves por conta |
| `SISGEO_JOB_MAX_HA` | 4500 | Tamanho da área (Web e Workflow) |
| `SISGEO_JOBS_MAX_GLOBAL` / `_PER_ORG` / `_PER_USER` | 3 / 1 / 1 | Análises ao mesmo tempo |
| `SISGEO_EE_USD_PER_EECU_H` | 0 | Preço do Earth Engine nas contas; use 0.40 no plano comercial |

Quando o orçamento do mês acaba, a revisão para e o mapa continua funcionando. Análise com falha não gasta a cota. O super admin não tem cota, mas
conta no orçamento.

## Colocar no ar

1. **Workflow** `sisgeo-worker`: deploy manual. O Build Command instala `zstandard`, nova dependência.
2. Rodar a tarefa `check` com entrada `[]`: precisa voltar `"ok": true` e `"modelo": "ok"`.
3. **Web**: deploy. Sozinho, não muda nada para os clientes.
4. No Web, `SISGEO_DEFAULT_ENGINE=6`. Testar uma área como super admin.
5. No Web, `SISGEO_RELEASE=todos`.

## Voltar atrás

| Problema | O que fazer no Web |
|---|---|
| Resultado ruim do motor 6 | `SISGEO_DEFAULT_ENGINE=5` (ou 4) |
| Custo ou abuso | `SISGEO_RELEASE=admin`: fecha para os clientes na hora |
| Workflows fora do ar | Nada: depois de falhas seguidas entra o motor 4. Para desligar, `SISGEO_EXECUTOR` vazio |
| Erro no código | Rollback do deploy do Web no Render. A coluna nova (`max_sisgeo_per_month`) pode ficar no banco |

As variáveis do motor e da liberação valem para as próximas análises; as que já estão na fila terminam com o motor pedido.

## Earth Engine e uso comercial

O registro gratuito do Earth Engine não cobre venda. O motor 6 não faz cálculo nele, mas o MapBiomas, o relevo, o solo, o clima, as construções e os
motores reserva ainda usam a conta. Antes de cobrar pelo SiSGeo, registre o projeto do Google Cloud para uso comercial e ajuste
`SISGEO_EE_USD_PER_EECU_H`.

## Visão 3D do mapa

- `app/static/js/area_3d.js` espelha o mapa plano (Leaflet) sobre o relevo com MapLibre, baixado só no primeiro uso. Não muda nenhum resultado.
- Altitude: Mapterhorn (Copernicus 30 m); se falhar, SRTM/NASA 30 m da AWS. São serviços públicos, sem garantia de disponibilidade.
- Fotos: só Esri. As regras do Google proíbem montar modelos 3D com as imagens dele. Pendente: contratar o uso comercial das imagens da Esri, que
  também aparecem no mapa 2D.

## Análise guardada (30 dias)

- `app/services/sisgeo_saved.py`, tabela `sisgeo_analysis_parts`: uma linha por parte (uso, correções, revisão com IA e a grade de 10 m dela, relevo, solo, clima, benfeitorias, restrições), achada pelo perímetro e visível só a quem a fez.
- Quem grava é o servidor, ao calcular cada parte (a revisão com IA, em `sisgeo_jobs._finished`, mesmo com a página fechada). Falha ao guardar vai para o log e não derruba a análise.
- Abrir um imóvel chama `/sisgeo/guardada`: até 30 dias volta da tabela, sem gastar cota; depois, `/sisgeo/analisar` com `nova=1` refaz e reaplica as correções. A revisão com IA nunca roda sozinha.
- Prévia do Corrigir não é guardada; só o que foi confirmado (`/sisgeo/correcoes`), sem mudar a data da análise.
- Mudou o perímetro ou excluiu o imóvel: a análise sai. Área não salva em Imóveis: sai em 2 dias.

## Motor 7 — Esri Local (`app/services/area_esri_engine.py`, 16/12/2026)

Motor rápido de processamento 100% local executado no **Render Workflows (`sisgeo-worker`)** para proteger a RAM do servidor Web, sem Earth Engine no cálculo, sem CBERS-4A do INPE e sem chamadas a LLMs:

- **Fontes baixadas em paralelo no instante 0:**
  1. **Esri World Imagery** (zoom adaptativo `17 → 14`, cache LRU em memória, alinhamento exato com o mapa de fundo da tela);
  2. **Altura de Dossel 10 m** (Meta & WRI DINOv3 v2, AWS Open Data, CC BY 4.0);
  3. **ESA WorldCover 10 m** (S3 público da ESA, sem Earth Engine);
  4. Mapa base de comparação (MapBiomas em cache ou ESA WorldCover).
- **Motor local em NumPy puro (modo streaming + mini-batches):**
  - 51 atributos multi-escala (cor perceptual, índices RGB, rugosidade `3/9/21 m`, micro-sombras, Structure Tensor direcional em luminância e `ExG` para fileiras de café/citros, dossel 10 m com abertura morfológica `3×3`, contexto `30/50 m` e WorldCover 10 m);
  - Ensemble nacional pré-treinado de 5 MLPs (`app/data/sisgeo_esri_modelo.npz`, 121 KB, treinado em 2.161 pontos humanos independentes a > 25 km das áreas de teste);
  - Auto-calibração local por consenso (Ridge + protótipos cosseno na iluminação exata da foto) + segmentação por **Superpixels SLIC** vetorizados sobre a imagem Esri.
- **Desempenho medido nos imóveis de referência (vs Motor 5):**
  - `es_vilavalerio` (142 ha): **3,88 s** (vs 40,4 s), **67,7–69,0%** 3 classes (vs 49,0% no Motor 5) e IoU de café **42,4%** (vs 10,7%);
  - `sp_bebedouro2` (500 ha): **4,03 s** (vs 62,9 s), **99,7%** 3 classes;
  - `mg_araguari` (1.000 ha): **5,73 s** (vs 107,4 s), **70,8%** 3 classes (vs 67,7% no Motor 5);
  - `ms_treslagoas` (2.000 ha): **4,56 s** (vs 163,3 s), **95,8%** 3 classes;
  - `ba_angico` (4.000 ha): **6,94 s** (vs 292,8 s), **51,9%** (limite físico de imagem única RGB em 4.000 ha vs série temporal Sentinel-2);
  - `caso-malhada` (Caatinga, ref ~206,5 ha): **2,95 s**, **192,8 ha** de vegetação nativa sem IA.
- **Como usar e colocar no ar:**
  1. Faça deploy do Workflow `sisgeo-worker` no Render (para incluir `area_esri_engine.py`, `sisgeo_esri_modelo.npz` e o contrato `1..7`).
  2. Teste na tela do SiSGeo com `?motor=7` (como super admin) ou defina `SISGEO_DEFAULT_ENGINE=7` no Web para todos os usuários; se falhar, cai automaticamente para `6 → 5 → 4 → 1`. Flags de diagnóstico do super admin: `sem_dossel`, `sem_worldcover`.
- **Pendência comercial:** assim como o mapa 2D e 3D, o uso comercial em escala das imagens da Esri requer contratação de licença junto à Esri.

### Motor 7 com textura em resolução nativa (16/12/2026)

O worker preserva os pixels do zoom Esri selecionado. Lê a foto em faixas sobrepostas e mede a repetição das fileiras em janelas vizinhas antes de consolidar as classes na grade de análise. Usa MapBiomas se a leitura já estiver no cache do processo e WorldCover nas demais consultas. A execução do Motor 7 dispensa credencial do GEE e chave de IA.

Medição local em processos novos, com WorldCover em toda a área. O acerto de três classes usa os pontos rotulados da janela de 1,2 km. A IoU mede a interseção entre a marcação de lavoura perene e o gabarito, dividida pela união das duas áreas.

| Imóvel | Acerto em três classes | IoU perene | Tempo com download | Pico do processo |
|---|---:|---:|---:|---:|
| Vila Valério | 72,5% | 49,4% | 4,81 s | 179 MiB |
| Bebedouro | 98,6% | 46,3% | 5,65 s | 237 MiB |
| Araguari | 73,2% | 19,2% | 5,12 s | 230 MiB |
| Três Lagoas | 74,6% | — | 10,50 s | 324 MiB |
| Angico | 85,9% | 75,3% | 8,41 s | 453 MiB |

O acerto agregado nos cinco imóveis foi de **81,2%**, ante **74,2%** na repetição local do código anterior com a mesma base WorldCover e **80,7%** na saída arquivada do Motor 5. O benchmark anterior de 77,7% do Motor 7 usava outra configuração da base. As cinco áreas orientaram o ajuste. A comparação entre motores mede o mapa consolidado e o tempo acima foi medido em Mac.

Em Três Lagoas, o motor acertou 54,4% dos pontos de silvicultura, abaixo dos 78,3% da repetição anterior com WorldCover. A confusão entre lavoura e pasto continua importante nessa área. Em Malhada, o motor estimou 239,62 ha de vegetação nativa sobre a base WorldCover, frente à referência de aproximadamente 206,5 ha, em 6,36 s. A confirmação das sugestões reproduziu os hectares do consolidado nos seis imóveis.

Para repetir a medição local com os gabaritos privados, execute `python -m scripts.sisgeo_teste_motor7` na raiz do projeto. A execução consulta as fontes públicas de imagem para cada imóvel, imprime as métricas e verifica a paridade de confirmação.
