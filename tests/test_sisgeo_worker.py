"""Executor do SiSGeo: contrato, falhas, execução local e isolamento do resto do sistema."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.services import area_analysis, area_check
from sisgeo_worker import __main__ as cli
from sisgeo_worker import contract, runner
from tests.test_area_analysis import SQUARE, _fake_check

ROOT = Path(__file__).resolve().parents[1]


def _job(**changes):
    return {**contract.JobInput("tarefa-1", SQUARE, 1).to_dict(), **changes}


def test_input_round_trip():
    job = contract.JobInput("tarefa-1", SQUARE, 5, ("svm_lin",), True)
    assert contract.parse_input(job.to_dict()) == job
    assert contract.parse_input(json.dumps(job.to_dict())) == job


@pytest.mark.parametrize("changes", [
    {"contract": 2}, {"contract": True}, {"job_id": ""}, {"job_id": "../x"}, {"job_id": "a\n"}, {"geometry": None}, {"geometry": "x"},
    {"engine": 9}, {"engine": "5"}, {"engine": True}, {"sources": "emb"}, {"sources": [1]}, {"profile": "sim"},
])
def test_invalid_input_is_refused_without_running(monkeypatch, changes):
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: pytest.fail("não deveria rodar"))
    out = runner.run(_job(**changes))
    assert out["status"] == "erro" and out["error"]["code"] == "entrada_invalida" and not out["error"]["retryable"]


def test_result_equals_the_web_result(monkeypatch):
    _fake_check(monkeypatch)
    web = area_check.check_land_use(json.dumps(SQUARE), 1)
    out = runner.run(_job())
    assert out["status"] == "ok" and out["job_id"] == "tarefa-1" and out["error"] is None
    assert {k: v for k, v in out["data"].items() if k != "elapsed_s"} == {k: v for k, v in web.items() if k != "elapsed_s"}
    assert out["metrics"]["peak_mb"] > 0


@pytest.mark.parametrize("error,code,retryable", [
    (area_check._EngineComputeError("Motivo: projeto-secreto"), "satelite_indisponivel", True),
    (area_analysis.AreaAnalysisError("Perímetro inválido."), "analise_recusada", False),
    (RuntimeError("senha=123"), "falha_inesperada", True),
])
def test_failures_follow_the_contract(monkeypatch, error, code, retryable):
    def broken(*args):
        raise error

    monkeypatch.setattr(area_check, "check_land_use", broken)
    out = runner.run(_job())
    assert (out["status"], out["error"]["code"], out["error"]["retryable"]) == ("erro", code, retryable)
    assert "secreto" not in json.dumps(out) and "senha" not in json.dumps(out)


def test_result_that_is_not_json_is_an_error(monkeypatch):
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: {"x": float("nan")})
    assert runner.run(_job())["error"]["code"] == "falha_inesperada"


def test_area_limit_is_configurable(monkeypatch):
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: {"ok": 1})
    monkeypatch.setenv("SISGEO_JOB_MAX_HA", "0.5")
    assert runner.run(_job())["error"]["code"] == "area_acima_do_limite"
    for invalid in ("abc", "-1", "nan", "inf", ""):
        monkeypatch.setenv("SISGEO_JOB_MAX_HA", invalid)
        assert runner.max_area_ha() == runner.DEFAULT_MAX_HA
    assert runner.run(_job())["status"] == "ok"


def test_command_line_accepts_geojson(monkeypatch, tmp_path):
    seen = []
    monkeypatch.setattr(area_check, "check_land_use", lambda g, v, d, s, p: seen.append((v, p)) or {"ok": 1})
    source, target = tmp_path / "area.geojson", tmp_path / "saida.json"
    source.write_text(json.dumps(SQUARE))
    assert cli.main([str(source), "-o", str(target), "--motor", "4", "--perfil"]) == 0
    assert seen == [(4, True)] and json.loads(target.read_text())["data"] == {"ok": 1}
    source.write_text(json.dumps(_job(contract=99)))
    assert cli.main([str(source), "-o", str(target)]) == 1


def test_worker_does_not_load_web_or_database():
    """Carrega o executor e o motor 5 completo em outro processo, sem as variáveis do site."""
    code = ("import sys, sisgeo_worker.runner; from app.services import area_check, area_vision, area_vision_ai; "
            "print([m for m in ('fastapi', 'sqlalchemy', 'psycopg', 'boto3', 'openai', 'app.main', 'app.db', 'app.models') if m in sys.modules])")
    env = {"PATH": os.environ["PATH"], "PYTHONPATH": str(ROOT)}
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def test_worker_versions_match_the_web():
    web = set((ROOT / "requirements.txt").read_text().splitlines())
    worker = [line for line in (ROOT / "sisgeo_worker/requirements.txt").read_text().splitlines() if line and not line.startswith("#")]
    assert worker and [line for line in worker if line not in web] == []
