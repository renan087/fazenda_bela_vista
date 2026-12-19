# Executor do SiSGeo

Roda a análise de uso do solo (motores 1 a 6) em um processo separado do servidor Web. Também monta o laudo em PDF
(`laudo.py`): no próprio serviço, um por vez, e no Workflow (tarefa `laudo`) só os grandes, com `SISGEO_LAUDO_WORKFLOW=1`
no serviço Web; entrada e PDF passam pelo R2, porque a tarefa aceita só 4 MB. O site só o usa com a fila ligada
(`SISGEO_EXECUTOR`, desligada por padrão; regras em `app/services/sisgeo_jobs.py`).

- `contract.py`: entrada e saída versionadas.
- `runner.py`: roda a tarefa e devolve sempre uma saída do contrato. Não conhece o fornecedor.
- `__main__.py`: execução local.
- `render_app.py`: entrada do Render Workflows; único arquivo que usa o SDK do Render.
- `requirements.txt`: só o que o executor usa.

O código dos motores continua em `app/services/area_*.py`, sem cópia. Há um teste que impede o executor de carregar
FastAPI, SQLAlchemy ou boto3.

## Rodar na máquina

Na raiz do projeto, com o `.env` configurado (o motor 6 usa a IA; os outros também consomem o Earth Engine):

```bash
python -m sisgeo_worker perimetro.geojson -o resultado.json
```

## Contrato (versão 1)

Entrada:

```json
{"contract": 1, "job_id": "abc123", "geometry": {"type": "Polygon", "coordinates": []}, "engine": 6, "sources": null, "profile": false}
```

Saída: `status` é `ok` (com `data`, igual ao que a tela já recebe) ou `erro` (com `error.code`, `error.message` e
`error.retryable`, que diz se vale tentar de novo). `metrics` traz duração, CPU e pico de memória.

| `error.code` | Tentar de novo? |
|---|---|
| `entrada_invalida` | Não |
| `area_acima_do_limite` | Não |
| `analise_recusada` | Não |
| `resultado_grande` | Não |
| `satelite_indisponivel` | Sim |
| `falha_inesperada` | Sim |

## Teste com áreas conferidas

`python -m scripts.sisgeo_teste_imoveis` mostra o plano; `rodar` executa no Render (cobrado) e mede custo, memória, tempo e
qualidade de cada área. O gabarito e os resultados ficam em `work/sisgeo-teste/`, fora do GitHub.

## Render Workflows

| Campo do painel | Valor |
|---|---|
| Name | `sisgeo-worker` |
| Language | Python 3 |
| Branch / Region | `main` / Oregon |
| Auto-Deploy | Off |
| Root Directory | vazio |
| Build Command | `pip install -r sisgeo_worker/requirements.txt` |
| Start Command | `python -m sisgeo_worker.render_app` |

O painel sugere `pip install -r requirements.txt`, que é o do servidor Web: troque pelo comando acima, ou o deploy falha por falta
do SDK.

Duas tarefas, ambas no plano Flex e sem novas tentativas do Render (quem repete é a fila do SiSFarm):

- `analyze`: a análise. Recebe o contrato de entrada.
- `check`: confere o modelo próprio, as imagens abertas, as credenciais e o Earth Engine, sem analisar nada. Entrada: `[]`. Rodar depois de cada deploy.

## Variáveis do Workflow

- `PYTHON_VERSION`: `3.12.8`.
- `EARTHENGINE_SERVICE_ACCOUNT`: JSON da conta de serviço, ou o caminho de um *Secret File*. Use uma conta só do executor, com os papéis
  *Earth Engine Resource Viewer* e *Service Usage Consumer*. O sistema pede ao Google só o acesso de leitura.
  Sem esta variável, só o motor 6 funciona, com o ESA WorldCover no lugar do MapBiomas. Nesse caso, defina também
  `SISGEO_DEFAULT_ENGINE=6` aqui, para a tarefa `check` aceitar a falta da conta.
- `EARTHENGINE_PROJECT`: projeto do Google Cloud.
- `ANTHROPIC_API_KEY`: dúvidas dos motores 5 e 6, só com o Haiku. Use uma chave só do executor.
- `SISGEO_JOB_MAX_HA` (padrão 4500) e `SISGEO_JOBS_TIMEOUT_MIN` (padrão 20): opcionais, iguais às do Web.
- `SISGEO_ESRI_MAX_TILES` (padrão 640): opcional. Partes da foto Esri por análise nos motores 7 e 8; com 144 a foto volta a perder definição acima de ~1.200 ha.

Nunca coloque `DATABASE_URL`, `SECRET_KEY` ou `RENDER_API_KEY` no Workflow: ele se recusa a iniciar.
