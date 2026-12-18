"""Comparação de perímetros privados. Por padrão só valida o plano, --render envia tarefas faturáveis."""
import argparse
import hashlib
import json
from pathlib import Path
import time

from app.core.config import get_settings
from app.services import area_analysis as aa, area_seasons
from app.services.sisgeo_executors import RenderExecutor
from sisgeo_worker import contract


def plan(cases):
    """Recebe um objeto JSON com nomes e geometrias GeoJSON. Alterna a ordem dos pares."""
    for i, (name, geom) in enumerate(cases.items()):
        shape = aa.describe_perimeter(geom, source="")["geometry"]
        payload = area_seasons.pack(aa.geometry_bounds(shape))
        if not payload:
            raise ValueError(f"{name}: prepare o Sentinel-2 antes do teste")
        for version in ((7, 8) if i % 2 else (8, 7)):
            job = contract.JobInput("pending", shape, version, seasons=payload if version == 8 else None)
            yield name, job.to_dict()


def execute(executor, job, folder):
    # A pasta identifica uma bateria. Uma retomada reutiliza a chave do mesmo trabalho.
    digest = hashlib.sha256((str(folder.resolve()) + json.dumps(job, sort_keys=True)).encode()).hexdigest()
    key = f"ab{job['engine']}-{digest[:32]}"
    file = folder / f"{key}.json"
    if not file.exists():
        ref = executor.submit(dict(job, job_id=key), key)
        print(key, ref, flush=True)
        end = time.monotonic() + 1800
        while True:
            status = executor.poll(ref)
            if status.state == "terminou":
                output = contract.parse_output(status.output, key)
                tmp = file.with_suffix(".tmp")
                tmp.write_text(json.dumps(output))
                tmp.replace(file)
                break
            if status.state != "rodando" or time.monotonic() >= end:
                raise RuntimeError(f"Verifique a execução {ref} ({status.state})")
            time.sleep(2)
    result = contract.parse_output(json.loads(file.read_text()), key)
    data = result.get("data") or {}
    if data.get("engine_version") != job["engine"]:
        raise RuntimeError(f"Motor indisponível ou reserva acionada em {key}")
    engine = data["engine"]
    if job["engine"] == 8 and "crop_cells" not in engine.get("multiscale", {}):
        raise RuntimeError("Worker anterior à versão com grade agrícola")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("areas", type=Path)
    parser.add_argument("--render", type=Path, metavar="PASTA_DE_RESULTADOS")
    args = parser.parse_args()
    jobs = list(plan(json.loads(args.areas.read_text())))
    print(len(jobs), "tarefas")
    if not args.render:
        return
    cfg = get_settings()
    if not cfg.render_api_key:
        raise SystemExit("RENDER_API_KEY não configurada no cliente")
    executor = RenderExecutor(cfg.render_api_key, cfg.sisgeo_render_task)
    args.render.mkdir(parents=True, exist_ok=True)
    for name, job in jobs:
        run = execute(executor, job, args.render)
        e = run["data"]["engine"]
        print(name, job["engine"], run["metrics"], e["esri_zoom"], e["esri_mpp"], e["fontes"], flush=True)


if __name__ == "__main__":
    main()
