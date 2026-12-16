"""Mede o Motor 7 local nos imóveis de referência. Execute com python -m scripts.sisgeo_teste_motor7.

As consultas externas usam a localização das áreas. Cada medição começa em um processo novo,
com cache de imagens vazio. O gabarito só é aberto depois de o motor produzir o mapa consolidado.
"""

from __future__ import annotations

import json
import multiprocessing
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from app.services import area_analysis, area_esri_engine
from scripts import sisgeo_teste_imoveis as regua
from sisgeo_worker.runner import _metrics


def medir(area: dict[str, Any]) -> dict[str, Any]:
    inicio, cpu = time.monotonic(), time.process_time()
    resultado = area_esri_engine.check_land_use_v7(area["geometry"])
    dados = {"id": area["id"], **_metrics(inicio, cpu), "base": resultado["engine"]["base"]}
    consolidado = resultado["consolidated"]
    hectares = {c["key"]: c["hectares"] for c in consolidado["classes"]}
    sugestoes = resultado["suggestions"]
    if sugestoes:
        confirmado = area_analysis.analyze_land_use(area["geometry"], corrections=sugestoes)
        finais = {c["key"]: c["hectares"] for c in confirmado["classes"]}
        delta = max(abs(hectares.get(k, 0) - finais.get(k, 0)) for k in hectares.keys() | finais.keys())
        dados["diferenca_confirmacao_ha"] = round(delta, 3)
        if delta > 0.02:
            raise ValueError(f"Confirmação divergiu em {area['id']}: {delta:.3f} ha")
    if "janela" in area:
        ref = regua.read_reference(area)
        mapa = regua.sample(consolidado, area["janela"], ref["size"])
        if mapa is None:
            raise ValueError("O motor não gerou o mapa consolidado.")
        matriz = regua.confusion(ref["truth"], mapa)
        qualidade = regua.score(ref["truth"], mapa)
        dados.update(matriz=matriz, acerto_3_classes_pct=regua.summary(matriz)["acerto_pct"],
                     perene_iou_pct=qualidade["perene_iou_pct"],
                     acerto_por_classe_pct=qualidade["por_classe_pct"])
    else:
        dados["vegetacao_ha"] = hectares.get("vegetacao", 0)
    return dados


def main() -> None:
    areas = regua.load_areas()
    malhada = json.loads((regua.FOLDER / "caso-malhada/car.json").read_text(encoding="utf-8"))
    areas.append({"id": "caso-malhada", "geometry": malhada["geometry"]})
    matrizes = []
    with ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn"), max_tasks_per_child=1) as pool:
        for area in areas:
            dados = pool.submit(medir, area).result()
            matriz = dados.pop("matriz", None)
            if matriz is not None:
                matrizes.append(matriz)
            print(json.dumps(dados, ensure_ascii=False), flush=True)
    total = [[sum(m[i][j] for m in matrizes) for j in range(len(regua.OUTCOMES))] for i in range(len(regua.MAIN))]
    print(json.dumps({"global_3_classes_pct": regua.summary(total)["acerto_pct"]}))


if __name__ == "__main__":
    main()
