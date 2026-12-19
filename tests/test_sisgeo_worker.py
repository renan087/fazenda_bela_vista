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


def test_executor_reads_the_photo_at_full_detail(monkeypatch):
    """Só o executor usa o limite maior de partes da foto. O valor é configurável e não vaza para fora da tarefa."""
    from app.services import area_esri_engine as esri

    seen = []
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: seen.append(esri.tile_budget.get()) or {"ok": 1})
    monkeypatch.delenv("SISGEO_ESRI_MAX_TILES", raising=False)
    assert runner.run(_job(engine=8))["status"] == "ok"
    monkeypatch.setenv("SISGEO_ESRI_MAX_TILES", "144")  # volta ao comportamento anterior sem trocar o código
    runner.run(_job(engine=7))
    for invalid in ("abc", "0", "-5", "999999"):
        monkeypatch.setenv("SISGEO_ESRI_MAX_TILES", invalid)
        assert esri.executor_tile_budget() == esri.EXECUTOR_MAX_TILES
    runner.run(_job(engine=1))
    assert seen == [esri.EXECUTOR_MAX_TILES, 144, None]
    assert esri.tile_budget.get() is None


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
    worker = [line for line in (ROOT / "sisgeo_worker/requirements.txt").read_text().splitlines() if line and not line.startswith(("#", "render=="))]
    assert worker and [line for line in worker if line not in web] == []


@pytest.fixture
def render_app(monkeypatch):
    """Carrega a entrada do Workflow com um SDK de mentira: o Web não instala o SDK do Render."""
    import importlib
    import types

    tasks = {}

    class Workflows:
        started = False

        def task(self, **options):
            return lambda fn: tasks.setdefault(fn.__name__, (fn, options))[0]

        def start(self):
            Workflows.started = True

    sdk = types.SimpleNamespace(Retry=lambda **k: k, TaskContext=object, Workflows=Workflows)
    monkeypatch.setitem(sys.modules, "render", sdk)
    monkeypatch.delitem(sys.modules, "sisgeo_worker.render_app", raising=False)
    for name in runner.FORBIDDEN:
        monkeypatch.delenv(name, raising=False)
    module = importlib.import_module("sisgeo_worker.render_app")
    yield module, tasks
    sys.modules.pop("sisgeo_worker.render_app", None)


def test_render_tasks_use_flex_without_provider_retries(render_app, monkeypatch):
    module, tasks = render_app
    assert set(tasks) == {"analyze", "check", "laudo_pdf"}
    assert all(o["plan"] == "flex" and o["retry"]["max_retries"] == 0 for _, o in tasks.values())
    assert tasks["analyze"][1]["timeout_seconds"] == 1200
    for raw, seconds in (("5", 300), ("0", 60), ("999", 3600), ("x", 1200)):
        monkeypatch.setenv("SISGEO_JOBS_TIMEOUT_MIN", raw)
        assert module.timeout_seconds() == seconds
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: {"ok": 1})
    assert tasks["analyze"][0](None, _job())["status"] == "ok"


def test_render_entry_refuses_the_site_secrets(render_app, monkeypatch):
    module, _ = render_app
    module.main()
    assert module.app.started
    monkeypatch.setenv("DATABASE_URL", "postgresql://usuario:senha@banco")
    with pytest.raises(SystemExit) as stop:
        module.main()
    assert "DATABASE_URL" in str(stop.value) and "senha" not in str(stop.value)


def test_wrong_build_command_is_explained(monkeypatch):
    """Com o requirements.txt da raiz (o do Web), o SDK falta: o log do deploy precisa dizer o que corrigir no painel."""
    import importlib

    assert "render==" in (ROOT / "sisgeo_worker/requirements.txt").read_text()
    monkeypatch.setitem(sys.modules, "render", None)
    monkeypatch.delitem(sys.modules, "sisgeo_worker.render_app", raising=False)
    with pytest.raises(SystemExit) as stop:
        importlib.import_module("sisgeo_worker.render_app")
    assert "pip install -r sisgeo_worker/requirements.txt" in str(stop.value)


def test_result_above_the_provider_limit_is_an_error(monkeypatch):
    monkeypatch.setattr(area_check, "check_land_use", lambda *a: {"x": "a" * contract.MAX_OUTPUT_BYTES})
    out = runner.run(_job())
    assert out["error"]["code"] == "resultado_grande" and not out["error"]["retryable"]


def test_self_check_never_returns_secrets(monkeypatch):
    import httpx

    from app.services import area_model, area_vision_ai

    from app.core.config import get_settings

    monkeypatch.setattr(area_model, "self_check", lambda: [2025, 2024])
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-segredo")
    for name in runner.FORBIDDEN:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(area_analysis, "_ee_credentials", lambda: {"client_email": "conta@x.iam", "private_key": "segredo", "project_id": "projeto-x"})
    monkeypatch.setattr(get_settings(), "earthengine_project", "projeto-x")
    monkeypatch.setattr(area_analysis, "_ee_headers", lambda creds: {"Authorization": "Bearer segredo"})
    answers = iter([httpx.Response(200, json={"result": 1}), httpx.Response(403, json={"error": "segredo"})])

    def post(url, **kwargs):
        answer = next(answers)
        answer.request = httpx.Request("POST", url)
        return answer

    monkeypatch.setattr(httpx, "post", post)
    good = runner.self_check()
    assert good["ok"] and good["earth_engine"] == "ok" and "haiku" in good["ia_modelo"] and good["ia_escalonamento"] is False
    bad = runner.self_check()
    assert not bad["ok"] and "403" in bad["earth_engine"]
    # Os motores locais funcionam sem Earth Engine. Credencial inválida continua sendo falha.
    monkeypatch.setattr(area_analysis, "_ee_credentials", lambda: None)
    monkeypatch.delenv("EARTHENGINE_SERVICE_ACCOUNT", raising=False)
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "5")
    assert not runner.self_check()["ok"]
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "6")
    assert runner.self_check()["ok"]
    monkeypatch.setattr(get_settings(), "sisgeo_default_engine", "7")
    monkeypatch.setattr(area_vision_ai, "resolve_vision_ai_config", lambda: ("", "", None))
    assert runner.self_check()["ok"]
    monkeypatch.setenv("EARTHENGINE_SERVICE_ACCOUNT", "{errada")
    assert not runner.self_check()["ok"]
    monkeypatch.setattr(area_model, "self_check", lambda: (_ for _ in ()).throw(RuntimeError("segredo")))
    assert runner.self_check()["modelo"] == "falhou (RuntimeError)"
    assert "segredo" not in json.dumps([good, bad]) and "conta@" not in json.dumps([good, bad])
