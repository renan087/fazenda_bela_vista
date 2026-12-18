"""Monta o PDF do laudo da Análise de área em um processo separado do servidor Web.

python -m sisgeo_worker.laudo entrada.json saida.pdf etapa.json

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
