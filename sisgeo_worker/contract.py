"""Contrato de entrada e saída do executor do SiSGeo.

Mudança que quebra quem já usa (campo removido, renomeado ou com outro sentido) sobe CONTRACT_VERSION; campo novo e
opcional não sobe. Só usa a biblioteca padrão, para o Web poder montar e ler tarefas sem carregar o motor.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from typing import Any

CONTRACT_VERSION = 1
ENGINES = (1, 2, 3, 4, 5, 6, 7, 8)
MAX_INPUT_BYTES = 3_000_000  # o Render Workflows aceita até 4 MB de argumentos por tarefa
MAX_OUTPUT_BYTES = 3_500_000  # idem para o resultado; a maior análise medida (4.500 ha) tem menos de 1 MB
_JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


class ContractError(ValueError):
    """Entrada fora do contrato. A mensagem pode ser mostrada ao usuário."""


@dataclass(frozen=True)
class JobInput:
    job_id: str
    geometry: dict[str, Any]
    engine: int = 5
    sources: tuple[str, ...] | None = None
    profile: bool = False  # mede o consumo do Earth Engine (EECU)

    seasons: dict[str, Any] | None = None
    buildings: list[list[list[float]]] | None = None  # contornos do Google Open Buildings (motores 7 e 8)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["sources"] = None if self.sources is None else list(self.sources)
        for name in ("seasons", "buildings"):
            if data[name] is None:
                data.pop(name)
        return {"contract": CONTRACT_VERSION, **data}


def parse_input(raw: Any) -> JobInput:
    """Confere a entrada (dicionário ou texto JSON) e devolve a tarefa."""
    if isinstance(raw, (str, bytes)):
        if len(raw) > MAX_INPUT_BYTES:
            raise ContractError("O perímetro é grande demais para processar.")
        try:
            raw = json.loads(raw)
        except ValueError as exc:
            raise ContractError("A tarefa não está em JSON válido.") from exc
    if not isinstance(raw, dict):
        raise ContractError("A tarefa precisa ser um objeto JSON.")
    version = raw.get("contract")
    if type(version) is not int or version != CONTRACT_VERSION:
        raise ContractError(f"Versão do contrato não suportada: {str(version)[:20]}.")
    job_id = raw.get("job_id")
    if not isinstance(job_id, str) or not _JOB_ID.fullmatch(job_id):
        raise ContractError("A tarefa está sem identificação válida.")
    geometry = raw.get("geometry")
    if not isinstance(geometry, dict) or not geometry:
        raise ContractError("A tarefa está sem perímetro.")
    engine = raw.get("engine", 5)
    if type(engine) is not int or engine not in ENGINES:
        raise ContractError("O motor precisa ser um número de 1 a 8.")
    sources = raw.get("sources")
    if sources is not None and not (isinstance(sources, list) and all(isinstance(s, str) for s in sources)):
        raise ContractError("As fontes precisam ser uma lista de textos.")
    profile = raw.get("profile", False)
    if not isinstance(profile, bool):
        raise ContractError("O campo profile precisa ser verdadeiro ou falso.")
    seasons = raw.get("seasons")
    if seasons is not None and (engine != 8 or not isinstance(seasons, dict)
                                or not isinstance(seasons.get("data"), str) or len(seasons["data"]) > MAX_INPUT_BYTES):
        raise ContractError("Histórico Sentinel-2 inválido.")
    buildings = raw.get("buildings")
    if buildings is not None and (engine not in (7, 8) or not _valid_buildings(buildings)):
        raise ContractError("Lista de construções inválida.")
    return JobInput(job_id, geometry, engine, None if sources is None else tuple(sources), profile, seasons, buildings)


def _valid_buildings(raw: Any) -> bool:
    """Lista de contornos [[lon, lat], ...]; conferida aqui sem carregar o motor."""
    return isinstance(raw, list) and len(raw) <= 12_000 and all(
        isinstance(ring, list) and 3 <= len(ring) <= 61
        and all(isinstance(p, list) and len(p) == 2 and all(type(v) in (int, float) for v in p) for p in ring)
        for ring in raw
    )


def summary(data: dict[str, Any]) -> str:
    """Uma linha para o log com o que participou da análise: motor, definição da foto, fontes presentes e ausentes."""
    engine = data.get("engine") if isinstance(data.get("engine"), dict) else {}
    parts = [f"motor={data.get('engine_version')}"]
    if engine.get("reserva"):
        parts.append(f"reserva_de={engine.get('reserva_de')}")
    if "esri_zoom" in engine:
        parts.append(f"esri=z{engine['esri_zoom']} {engine.get('esri_mpp')}m/px partes={engine.get('esri_tiles')} "
                     f"repetidas={engine.get('esri_retried_tiles', 0)}{'' if engine.get('esri_full_detail', True) else ' DEFINICAO_REDUZIDA'}")
    scales = engine.get("multiscale")
    if isinstance(scales, dict):
        parts.append(f"detalhe={scales.get('detail_tiles')}/{scales.get('detail_requested')} "
                     f"s2={scales.get('s2_source')} grade={scales.get('crop_source')}")
    parts.append(f"fontes={','.join(engine.get('fontes') or []) or '-'}")
    parts.append(f"faltando={','.join(engine.get('fontes_faltando') or []) or '-'}")
    if engine.get("build"):
        parts.append(f"versao={engine['build']}")
    return " ".join(parts)


def success(job_id: str, data: dict[str, Any], metrics: dict[str, Any]) -> dict[str, Any]:
    return {"contract": CONTRACT_VERSION, "job_id": job_id, "status": "ok", "data": data, "error": None, "metrics": metrics}


def failure(job_id: str, code: str, message: str, *, retryable: bool, metrics: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"contract": CONTRACT_VERSION, "job_id": job_id, "status": "erro", "data": None,
            "error": {"code": code, "message": message, "retryable": retryable}, "metrics": metrics or {}}


def parse_output(raw: Any, job_id: str) -> dict[str, Any]:
    """Confere a saída recebida do executor antes de gravar. Recusa a resposta de outra tarefa ou fora do contrato."""
    if not isinstance(raw, dict) or type(raw.get("contract")) is not int or raw["contract"] != CONTRACT_VERSION:
        raise ContractError("Saída fora do contrato.")
    if raw.get("job_id") != job_id:
        raise ContractError("Saída de outra tarefa.")
    metrics = raw.get("metrics")
    if not isinstance(metrics, dict):
        raise ContractError("Saída sem métricas.")
    if raw.get("status") == "ok":
        data = raw.get("data")
        if not isinstance(data, dict) or data.get("engine_version") not in ENGINES or not isinstance(data.get("engine"), dict) \
                or not isinstance(data.get("suggestions"), list):
            raise ContractError("Saída sem o resultado da análise.")
        try:
            size = len(json.dumps(data, allow_nan=False))
        except (TypeError, ValueError) as exc:
            raise ContractError("Resultado fora do formato JSON.") from exc
        if size > MAX_OUTPUT_BYTES:
            raise ContractError("Resultado grande demais.")
    elif raw.get("status") == "erro":
        error = raw.get("error")
        if not isinstance(error, dict) or not all(isinstance(error.get(k), t) for k, t in
                                                  (("code", str), ("message", str), ("retryable", bool))):
            raise ContractError("Saída de erro incompleta.")
    else:
        raise ContractError("Saída com situação desconhecida.")
    return raw
