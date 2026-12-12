"""Execução local: python -m sisgeo_worker perimetro.geojson -o resultado.json (usa o Earth Engine de verdade)."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import uuid
from pathlib import Path

from sisgeo_worker import contract, runner


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sisgeo_worker", description="Roda uma análise do SiSGeo fora do servidor Web.")
    parser.add_argument("entrada", type=Path, help="tarefa no formato do contrato ou um perímetro em GeoJSON")
    parser.add_argument("-o", "--saida", type=Path, help="arquivo do resultado (sem ele, sai na tela)")
    parser.add_argument("--motor", type=int, choices=contract.ENGINES, default=5, help="motor usado com GeoJSON (padrão: 5)")
    parser.add_argument("--perfil", action="store_true", help="mede o consumo do Earth Engine, com GeoJSON")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(levelname)s %(name)s: %(message)s")

    try:
        raw = json.loads(args.entrada.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        parser.error(f"não consegui ler {args.entrada}: {exc}")
    if isinstance(raw, dict) and "contract" not in raw:
        raw = contract.JobInput(uuid.uuid4().hex, raw, args.motor, profile=args.perfil).to_dict()

    output = runner.run(raw)
    text = json.dumps(output, ensure_ascii=False)
    if args.saida:
        args.saida.write_text(text, encoding="utf-8")
    else:
        print(text)
    print(f"{output['status']} · {output['metrics']}", file=sys.stderr)
    return 0 if output["status"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
