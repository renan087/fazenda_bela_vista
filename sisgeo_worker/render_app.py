"""Entrada do Render Workflows: python -m sisgeo_worker.render_app

Único arquivo que conhece o SDK do Render. As novas tentativas são decididas pela fila do SiSFarm, por isso retry = 0:
com as duas pontas repetindo, uma falha poderia rodar (e custar) até 9 vezes.
"""

from __future__ import annotations

import logging
import os
import sys

# Uma tarefa flex dispõe de até uma CPU. Evita a disputa entre threads BLAS
# nas multiplicações das matrizes pequenas do classificador.
os.environ["OPENBLAS_NUM_THREADS"] = "1"

try:
    from render import Retry, TaskContext, Workflows
except ModuleNotFoundError as exc:
    if exc.name != "render":
        raise
    sys.exit("O SDK do Render não foi instalado. No painel do Workflow, o Build Command precisa ser: "
             "pip install -r sisgeo_worker/requirements.txt (o requirements.txt da raiz é o do servidor Web).")

from sisgeo_worker import laudo, runner

PLAN = "flex"  # até 1 CPU e 4 GB, cobrado pelo uso
DEFAULT_TIMEOUT_MIN = 20
NO_RETRY = Retry(max_retries=0, wait_duration_ms=1000, backoff_scaling=1)

app = Workflows()


def timeout_seconds() -> int:
    """SISGEO_JOBS_TIMEOUT_MIN, a mesma variável do Web. Lida no deploy do Workflow."""
    try:
        minutes = int(os.getenv("SISGEO_JOBS_TIMEOUT_MIN", "").strip() or DEFAULT_TIMEOUT_MIN)
    except ValueError:
        minutes = DEFAULT_TIMEOUT_MIN
    return min(max(minutes, 1), 60) * 60


@app.task(name="analyze", plan=PLAN, timeout_seconds=timeout_seconds(), retry=NO_RETRY)
def analyze(ctx: TaskContext, job: dict) -> dict:
    return runner.run(job)


@app.task(name="laudo", plan=PLAN, timeout_seconds=300, retry=NO_RETRY)
def laudo_pdf(ctx: TaskContext, job: dict) -> dict:
    """Laudo em PDF grande ou com a fila do site cheia: entrada e PDF passam pelo armazenamento de arquivos."""
    return laudo.run_remote(job)


@app.task(name="check", plan=PLAN, timeout_seconds=120, retry=NO_RETRY)
def check(ctx: TaskContext) -> dict:
    """Confere a configuração sem analisar nada: não baixa imagens nem chama a IA."""
    return runner.self_check()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    found = runner.forbidden_variables()
    if found:
        sys.exit(f"Retire estas variáveis do Workflow, o executor não pode tê-las: {', '.join(found)}")
    app.start()


if __name__ == "__main__":
    main()
