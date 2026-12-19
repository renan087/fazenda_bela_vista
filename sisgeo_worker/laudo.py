"""Monta o PDF do laudo da Análise de área fora do servidor Web.

No próprio serviço: python -m sisgeo_worker.laudo entrada.json saida.pdf etapa.json
No Render Workflows (laudos grandes): run_remote, que baixa a entrada e envia o PDF por endereços temporários do
armazenamento de arquivos, porque o Workflow aceita só 4 MB por tarefa.

entrada.json: {"payload": dados do laudo, "summary": resumo, "meta": número e código}. Enquanto monta, grava a etapa e a
porcentagem em etapa.json, para a tela acompanhar. Não usa banco nem segredos do site: quando termina, o processo sai e
devolve toda a memória ao sistema.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def _progress_writer(path: Path):
    def write(stage: str, percent: int) -> None:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"stage": stage, "progress": int(percent)}, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)

    return write


def build(job: dict, progress=None) -> bytes:
    from app.services import area_report

    payload, summary, meta = job["payload"], job["summary"], job["meta"]
    form = payload.get("form") or {}
    return area_report.build_pdf(
        summary, meta,
        uso=payload.get("uso") or {}, relevo=payload.get("relevo") if summary.get("relevo") else None,
        restricoes=payload.get("restricoes") if summary.get("restricoes") else None,
        benfeitorias=payload.get("benfeitorias") if summary.get("benfeitorias") else None,
        geometry=(payload.get("perimeter") or {}).get("geometry"), logo=area_report.decode_logo(form.get("logo")),
        progress=progress,
    )


CONTRACT = 1
MAX_INPUT_BYTES = 60 * 1024 * 1024


def run_remote(job: dict, client=None) -> dict:
    """Tarefa "laudo" do Workflow: {"contract", "job_id", "input_url", "output_url"}. Nunca levanta exceção."""
    import time

    import httpx

    from sisgeo_worker import runner

    started, cpu_started = time.monotonic(), time.process_time()
    job_id = str(job.get("job_id") or "")[:64] if isinstance(job, dict) else ""

    def out(status: str, error: dict | None = None, size: int = 0) -> dict:
        return {"contract": CONTRACT, "job_id": job_id, "status": status, "error": error, "bytes": size,
                "metrics": runner._metrics(started, cpu_started)}

    if not (isinstance(job, dict) and job.get("contract") == CONTRACT and job_id
            and str(job.get("input_url", "")).startswith("https://") and str(job.get("output_url", "")).startswith("https://")):
        return out("erro", {"code": "entrada_invalida", "message": "Pedido de laudo fora do contrato.", "retryable": False})
    own = client is None
    client = client or httpx.Client(timeout=httpx.Timeout(120, connect=10))
    try:
        got = client.get(job["input_url"])
        got.raise_for_status()
        if len(got.content) > MAX_INPUT_BYTES:
            return out("erro", {"code": "entrada_grande", "message": "Os dados do laudo passaram do limite.", "retryable": False})
        pdf = build(json.loads(got.content))
        sent = client.put(job["output_url"], content=pdf)
        sent.raise_for_status()
        return out("ok", size=len(pdf))
    except Exception as exc:  # o Web decide se tenta de novo (no próprio serviço)
        return out("erro", {"code": "falha_inesperada", "message": type(exc).__name__, "retryable": True})
    finally:
        if own:
            client.close()


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 3:
        print("uso: python -m sisgeo_worker.laudo entrada.json saida.pdf etapa.json", file=sys.stderr)
        return 2
    source, target, stage = (Path(a) for a in args)
    job = json.loads(source.read_text(encoding="utf-8"))
    pdf = build(job, _progress_writer(stage))
    tmp = target.with_suffix(".tmp")
    tmp.write_bytes(pdf)
    os.replace(tmp, target)
    return 0


if __name__ == "__main__":
    sys.exit(main())
