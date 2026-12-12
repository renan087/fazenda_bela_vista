# Executor do SiSGeo

Roda a análise de uso do solo (motores 1 a 5) em um processo separado do servidor Web. O site só o usa com a fila ligada
(`SISGEO_EXECUTOR`, desligada por padrão; regras em `app/services/sisgeo_jobs.py`). Falta a integração com o Render Workflows.

- `contract.py`: entrada e saída versionadas.
- `runner.py`: roda a tarefa e devolve sempre uma saída do contrato. Não conhece o fornecedor.
- `__main__.py`: execução local.
- `requirements.txt`: só o que o executor usa.

O código dos motores continua em `app/services/area_*.py`, sem cópia. Há um teste que impede o executor de carregar
FastAPI, SQLAlchemy ou boto3.

## Rodar na máquina

Na raiz do projeto, com o `.env` configurado (consome o Earth Engine e, no motor 5, a IA):

```bash
python -m sisgeo_worker perimetro.geojson -o resultado.json
```

## Contrato (versão 1)

Entrada:

```json
{"contract": 1, "job_id": "abc123", "geometry": {"type": "Polygon", "coordinates": []}, "engine": 5, "sources": null, "profile": false}
```

Saída: `status` é `ok` (com `data`, igual ao que a tela já recebe) ou `erro` (com `error.code`, `error.message` e
`error.retryable`, que diz se vale tentar de novo). `metrics` traz duração, CPU e pico de memória.

| `error.code` | Tentar de novo? |
|---|---|
| `entrada_invalida` | Não |
| `area_acima_do_limite` | Não |
| `analise_recusada` | Não |
| `satelite_indisponivel` | Sim |
| `falha_inesperada` | Sim |

## Variáveis de ambiente

- `EARTHENGINE_SERVICE_ACCOUNT` e `EARTHENGINE_PROJECT`: obrigatórias.
- `ANTHROPIC_API_KEY`: dúvidas do motor 5; sem ela, seguem como dúvida.
- `SISGEO_JOB_MAX_HA`: área máxima por tarefa (padrão 4500).

Não configure `DATABASE_URL` nem `SECRET_KEY` no executor: ele não acessa o banco.
