"""Teste do motor 5 no Render Workflows em áreas com gabarito conferido: custo, memória, tempo e qualidade de cada uma.

    python -m scripts.sisgeo_teste_imoveis              mostra o plano, sem executar nada
    python -m scripts.sisgeo_teste_imoveis rodar [id]   executa (cobrado): todas as áreas pendentes ou só uma
    python -m scripts.sisgeo_teste_imoveis relatorio    refaz o relatório com os resultados salvos

Uma execução por vez e nenhuma repetição automática. Não usa o banco. O gabarito e os resultados ficam em
work/sisgeo-teste/, fora do GitHub, que é público. A chave do Render é pedida na hora e não é gravada.
"""

from __future__ import annotations

import argparse
import base64
import getpass
import io
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from PIL import Image

from app.services import area_analysis as aa
from app.services.sisgeo_executors import RenderExecutor
from app.services.sisgeo_jobs import FLEX_CPU_USD_H, FLEX_GB_USD_H, FLEX_MAX_USD_H
from sisgeo_worker import contract

FOLDER = Path(__file__).resolve().parents[1] / "work" / "sisgeo-teste"
TASK = "sisgeo-worker/analyze"
TIMEOUT_MIN = 20  # o mesmo do Workflow (SISGEO_JOBS_TIMEOUT_MIN)
EE_USD_H = 0.40  # Earth Engine no plano comercial; hoje o uso é não comercial e não é cobrado
WORST_USD = TIMEOUT_MIN / 60 * FLEX_MAX_USD_H

# Grupos da régua. O gabarito guarda a posição do grupo em cada ponto (0 = sem gabarito).
GROUPS = ("perene", "lavoura", "pastagem", "vegetacao", "silvicultura", "agua", "construcoes", "solo", "mosaico")
OF_CLASS = {"lavoura_perene": "perene", "campo_nativo": "vegetacao", "solo_exposto": "solo"}
# Régua de três classes: só lavoura (anual ou perene), pastagem e vegetação nativa, sem cobrar a cultura.
# Ponto do gabarito fora das três não conta. Resposta do mapa fora das três ("mosaico", água, construções…) conta como erro.
MAIN = ("Lavoura", "Pastagem", "Vegetação nativa")
TO_MAIN = {"perene": 0, "lavoura": 0, "pastagem": 1, "vegetacao": 2}
OUTCOMES = (*MAIN, "Mosaico", "Outra")
# Código do mapa consolidado (1 = primeira classe do sistema) → grupo da régua.
OF_CODE = {0: 0, **{i + 1: GROUPS.index(OF_CLASS.get(g["key"], g["key"])) + 1 for i, g in enumerate(aa.GROUPS)}}


def load_areas() -> list[dict[str, Any]]:
    path = FOLDER / "areas.json"
    if not path.exists():
        sys.exit(f"Não achei {path}. O gabarito existe só na máquina onde foi preparado.")
    return json.loads(path.read_text(encoding="utf-8"))


def read_reference(area: dict[str, Any]) -> dict[str, bytes]:
    """Gabarito, MapBiomas e motor 4 na mesma grade, cada um com o grupo de cada ponto."""
    with Image.open(FOLDER / f"gabarito_{area['id']}.png") as image:
        size = image.size
        return {"size": size, **dict(zip(("truth", "mapbiomas", "motor4"), (band.tobytes() for band in image.convert("RGB").split())))}


def sample(consolidated: dict[str, Any], window: list[float], size: tuple[int, int]) -> bytes | None:
    """Mapa consolidado lido nos pontos do gabarito (window = oeste, sul, leste, norte)."""
    overlay = consolidated.get("overlay")
    if not overlay:
        return None
    with Image.open(io.BytesIO(base64.b64decode(overlay.split(",", 1)[1]))) as image:
        width, height = image.size
        codes = image.tobytes()  # modo P: o valor é o código da classe
    (south, west), (north, east) = consolidated["overlay_bounds"]
    w, s, e, n = window
    xs = [int((w + (x + 0.5) / size[0] * (e - w) - west) / (east - west) * width) for x in range(size[0])]
    ys = [int((north - (n - (y + 0.5) / size[1] * (n - s))) / (north - south) * height) for y in range(size[1])]
    return bytes(OF_CODE.get(codes[y * width + x], 0) if 0 <= x < width and 0 <= y < height else 0 for y in ys for x in xs)


def score(truth: bytes, predicted: bytes) -> dict[str, Any]:
    """Acerto por ponto, só onde há gabarito, e sobreposição (IoU) das culturas perenes."""
    total = hits = both = either = 0
    by_group: dict[str, list[int]] = {}
    for t, p in zip(truth, predicted):
        if not t:
            continue
        total += 1
        hits += t == p
        group = by_group.setdefault(GROUPS[t - 1], [0, 0])
        group[0] += t == p
        group[1] += 1
        both += t == 1 and p == 1
        either += t == 1 or p == 1
    return {"pontos": total, "acerto_pct": round(100 * hits / total, 1) if total else None,
            "perene_iou_pct": round(100 * both / either, 1) if either else None,
            "por_classe_pct": {k: round(100 * v[0] / v[1], 1) for k, v in by_group.items()}}


def confusion(truth: bytes, predicted: bytes) -> list[list[int]]:
    """Pontos por classe do gabarito (linhas: MAIN) e resposta do mapa (colunas: OUTCOMES)."""
    matrix = [[0] * len(OUTCOMES) for _ in MAIN]
    for t, p in zip(truth, predicted):
        row = TO_MAIN.get(GROUPS[t - 1]) if t else None
        if row is not None:
            name = GROUPS[p - 1] if p else ""
            matrix[row][TO_MAIN.get(name, 3 if name == "mosaico" else 4)] += 1
    return matrix


def summary(matrix: list[list[int]]) -> dict[str, float | None]:
    """Acerto sobre todos os pontos, acerto só onde o mapa deu uma das três classes e quanto ele respondeu."""
    total, hits = sum(map(sum, matrix)), sum(matrix[i][i] for i in range(len(MAIN)))
    answered = sum(sum(row[:len(MAIN)]) for row in matrix)
    pct = lambda a, b: round(100 * a / b, 1) if b else None  # noqa: E731
    return {"acerto_pct": pct(hits, total), "acerto_respondidos_pct": pct(hits, answered), "respondido_pct": pct(answered, total)}


def three_classes(area: dict[str, Any]) -> dict[str, list[list[int]]] | None:
    """Matrizes refeitas com a saída salva, sem nova execução."""
    path = FOLDER / f"saida_{area['id']}.json"
    if not path.exists():
        return None
    consolidated = (json.loads(path.read_text(encoding="utf-8")).get("data") or {}).get("consolidated") or {}
    reference = read_reference(area)
    predicted = sample(consolidated, area["janela"], reference["size"])
    if predicted is None:
        return None
    return {"motor5": confusion(reference["truth"], predicted),
            **{k: confusion(reference["truth"], reference[k]) for k in ("motor4", "mapbiomas")}}


def measure(area: dict[str, Any], output: dict[str, Any], run: dict[str, Any], total_s: float) -> dict[str, Any]:
    """Números de uma execução já conferida pelo contrato."""
    metrics, data = output["metrics"], output.get("data") or {}
    number = lambda value: float(value) if isinstance(value, (int, float)) else 0.0  # noqa: E731
    cpu_usd = number(metrics.get("cpu_s")) / 3600 * FLEX_CPU_USD_H
    memory_usd = number(metrics.get("elapsed_s")) / 3600 * number(metrics.get("peak_mb")) / 1024 * FLEX_GB_USD_H
    ai, vision = data.get("vision_ai") or {}, data.get("vision") or {}
    ai_usd, eecu_s = number(ai.get("total_cost_usd")), data.get("eecu_s")
    row = {"id": area["id"], "nome": area["nome"], "area_ha": round(area["area_ha"], 1), "situacao": output["status"],
           "erro": (output.get("error") or {}).get("message"),
           "tempo": {"analise_s": metrics.get("elapsed_s"), "total_s": round(total_s, 1), "inicio": run.get("startedAt"), "fim": run.get("completedAt")},
           "cpu_s": metrics.get("cpu_s"), "memoria_mb": metrics.get("peak_mb"), "eecu_s": eecu_s,
           "custo_usd": {"cpu": cpu_usd, "memoria": memory_usd, "ia": ai_usd, "cobrado": cpu_usd + memory_usd + ai_usd,
                         "earth_engine_se_comercial": None if eecu_s is None else number(eecu_s) / 3600 * EE_USD_H}}
    if output["status"] != "ok":
        return row
    consolidated = data.get("consolidated") or {}
    total_ha = consolidated.get("perimeter_area_ha") or area["area_ha"]
    row.update(motor_usado=data.get("engine_version"), imagem_2m=bool(vision.get("available")), motivo_sem_2m=vision.get("reason"),
               ia_consultas=len(ai.get("resolved") or []), ia_modelo=ai.get("fast_model"),
               duvida_pct=round(100 * number((consolidated.get("by_status_ha") or {}).get("duvida_pendente")) / total_ha, 1),
               classes={c["key"]: c["hectares"] for c in consolidated.get("classes") or []})
    reference = read_reference(area)
    predicted = sample(consolidated, area["janela"], reference["size"])
    row["qualidade"] = {"motor5": score(reference["truth"], predicted) if predicted else None,
                        **{k: score(reference["truth"], reference[k]) for k in ("mapbiomas", "motor4")}}
    return row


def execute(executor: RenderExecutor, area: dict[str, Any], poll_s: float = 5) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Uma execução. Devolve a saída do contrato e a medição. Interrompida (Ctrl+C) ou sem resposta, é cancelada no Render."""
    job_id = f"teste-{area['id']}-{datetime.now():%Y%m%d%H%M%S}"
    started = time.monotonic()
    ref = executor.submit(contract.JobInput(job_id, area["geometry"], 5, profile=True).to_dict(), job_id)
    print(f"  execução {ref}", flush=True)
    try:
        while True:
            if time.monotonic() - started > (TIMEOUT_MIN + 10) * 60:
                raise TimeoutError("a execução passou do prazo")
            try:
                state = executor.poll(ref)
            except Exception as exc:  # consulta sem resposta não encerra a análise
                print(f"  consulta falhou ({type(exc).__name__}); tentando de novo", flush=True)
                state = None
            if state is not None and state.state != "rodando":
                break
            time.sleep(poll_s)
    except BaseException:
        stopped = False
        for _ in range(5):
            try:
                stopped = executor.cancel(ref)
            except Exception:
                stopped = False
            if stopped:
                break
            time.sleep(poll_s)
        print("  execução cancelada no Render" if stopped else f"  ATENÇÃO: confira e cancele {ref} no painel do Render", flush=True)
        raise
    total = time.monotonic() - started
    if state.state != "terminou":
        reason = "cancelada no painel" if state.state == "cancelado" else "caiu, faltou memória ou passou do prazo: veja o log no Render"
        return None, {"id": area["id"], "nome": area["nome"], "area_ha": round(area["area_ha"], 1), "situacao": "erro", "erro": reason,
                      "custo_usd": {"cobrado": total / 3600 * FLEX_MAX_USD_H}, "tempo": {"total_s": round(total, 1)}}
    output = contract.parse_output(state.output, job_id)
    try:
        run = executor._details(ref) or {}
    except Exception:
        run = {}
    return output, measure(area, output, run, total)


def report(rows: list[dict[str, Any]]) -> str:
    def show(value: Any, digits: int = 1, suffix: str = "") -> str:
        return "—" if value is None else f"{value:.{digits}f}{suffix}".replace(".", ",")

    lines = ["# Motor 5 no Render Workflows: medição por área", "", "## Consumo", "",
             "| Área | Hectares | Situação | Análise (s) | Total com espera (s) | CPU (s) | Memória (MB) | EECU·s | Render (US$) | IA (US$) | Total cobrado (US$) | Earth Engine se comercial (US$) |",
             "|---|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for r in rows:
        cost, when = r["custo_usd"], r["tempo"]
        render = None if "cpu" not in cost else cost["cpu"] + cost["memoria"]
        lines.append(f"| {r['nome']} | {show(r['area_ha'])} | {r['situacao']} | {show(when.get('analise_s'))} | {show(when['total_s'])} | "
                     f"{show(r.get('cpu_s'))} | {show(r.get('memoria_mb'), 0)} | {show(r.get('eecu_s'), 0)} | {show(render, 4)} | "
                     f"{show(cost.get('ia'), 4)} | {show(cost['cobrado'], 4)} | {show(cost.get('earth_engine_se_comercial'), 4)} |")
    lines += ["", f"**Total cobrado (estimado): US$ {show(sum(r['custo_usd']['cobrado'] for r in rows), 4)}**", "", "## Qualidade", "",
              "| Área | Motor 5 | Motor 4 | MapBiomas | Perenes: Motor 5 | Perenes: Motor 4 | Em dúvida | Imagem de 2 m | Consultas à IA |",
              "|---|--:|--:|--:|--:|--:|--:|---|--:|"]
    for r in rows:
        q = r.get("qualidade")
        if not q:
            lines.append(f"| {r['nome']} | não medida: {r.get('erro') or 'sem mapa'} |" + " |" * 7)
            continue
        m5 = q["motor5"] or {}
        lines.append(f"| {r['nome']} | {show(m5.get('acerto_pct'), 1, '%')} | {show(q['motor4']['acerto_pct'], 1, '%')} | {show(q['mapbiomas']['acerto_pct'], 1, '%')} | "
                     f"{show(m5.get('perene_iou_pct'), 1, '%')} | {show(q['motor4']['perene_iou_pct'], 1, '%')} | {show(r['duvida_pct'], 1, '%')} | "
                     f"{'sim' if r['imagem_2m'] else 'não'} | {r.get('ia_consultas') or 0} |")
    areas = {a["id"]: a for a in load_areas()}
    measured = [(r["nome"], m) for r in rows if r.get("qualidade") and (m := three_classes(areas[r["id"]]))]
    lines += ["", "## Qualidade em três classes (lavoura, pastagem e vegetação nativa)", "",
              "| Área | Motor 5 | Motor 4 | MapBiomas | Motor 5 só onde respondeu | Motor 5: quanto respondeu |", "|---|--:|--:|--:|--:|--:|"]
    for name, m in measured:
        five = summary(m["motor5"])
        lines.append(f"| {name} | {show(five['acerto_pct'], 1, '%')} | {show(summary(m['motor4'])['acerto_pct'], 1, '%')} | "
                     f"{show(summary(m['mapbiomas'])['acerto_pct'], 1, '%')} | {show(five['acerto_respondidos_pct'], 1, '%')} | {show(five['respondido_pct'], 1, '%')} |")
    tables = [(name, m["motor5"]) for name, m in measured]
    if len(tables) > 1:
        tables.append(("Todas as áreas juntas", [[sum(m[i][j] for _, m in tables) for j in range(len(OUTCOMES))] for i in range(len(MAIN))]))
    for name, matrix in tables:
        lines += ["", f"### Matriz de confusão do Motor 5: {name}", "", "% dos pontos de cada classe do gabarito.", "",
                  f"| Gabarito ↓ · Mapa → | {' | '.join(OUTCOMES)} | Pontos |", "|---|" + "--:|" * (len(OUTCOMES) + 1)]
        for label, values in zip(MAIN, matrix):
            count = sum(values)
            lines.append(f"| {label} | " + " | ".join(show(100 * v / count if count else None, 1, "%") for v in values) + f" | {count} |")
    lines += ["", "- Três classes: anual e perene contam como lavoura. Eucalipto, água, construções e solo do gabarito ficam fora da conta.",
              "- Acerto: pontos do mapa iguais ao gabarito, só na janela de 1,2 km conferida no centro de cada área.",
              "- Perenes: sobreposição entre o pomar ou café do mapa e o do gabarito.",
              "- Motor 4: medido antes, só na janela de 1,2 km. O Motor 5 recebe a área inteira.",
              "- Os custos usam os preços públicos do Render; o valor oficial é o da fatura."]
    return "\n".join(lines) + "\n"


def saved() -> list[dict[str, Any]]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in (FOLDER / f"medicao_{a['id']}.json" for a in load_areas()) if p.exists()]


def main(argv: list[str] | None = None, executor: RenderExecutor | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m scripts.sisgeo_teste_imoveis", description=__doc__.splitlines()[0])
    parser.add_argument("acao", nargs="?", choices=("plano", "rodar", "relatorio"), default="plano")
    parser.add_argument("area", nargs="?", help="roda só esta área, mesmo que já tenha resultado")
    parser.add_argument("--teto", type=float, default=0.70, help="para quando o gasto estimado chegar a este valor em US$ (padrão: 0,70)")
    args = parser.parse_args(argv)
    areas = load_areas()
    if args.acao == "relatorio":
        text = report(saved())
        (FOLDER / "relatorio.md").write_text(text, encoding="utf-8")
        print(text)
        return 0
    if args.area and args.area not in {a["id"] for a in areas}:
        parser.error(f"área desconhecida; use uma destas: {', '.join(a['id'] for a in areas)}")
    todo = [a for a in areas if a["id"] == args.area or (not args.area and not (FOLDER / f"medicao_{a['id']}.json").exists())]
    print(f"{len(todo)} área(s), uma por vez, no Motor 5:")
    for a in todo:
        print(f"  {a['id']:16} {a['area_ha']:8.1f} ha  {a['nome']}")
    print(f"Pior caso no Render: US$ {WORST_USD:.2f} por área. A IA (Haiku) é cobrada à parte, na Anthropic.")
    if args.acao == "plano" or not todo:
        return 0
    if input("Isto gera cobrança no Render e na Anthropic. Digite RODAR para continuar: ").strip() != "RODAR":
        print("Nada foi executado.")
        return 1
    if executor is None:
        token = os.getenv("RENDER_API_KEY", "").strip() or getpass.getpass("RENDER_API_KEY (não aparece na tela): ").strip()
        if not token:
            sys.exit("Sem a chave, nada foi executado.")
        executor = RenderExecutor(token, TASK)
    spent = 0.0
    for a in todo:
        if spent + WORST_USD > args.teto:
            print(f"Parei: a próxima área poderia passar do teto de US$ {args.teto:.2f} (gasto até aqui: US$ {spent:.4f}).")
            break
        print(f"{a['nome']} ({a['area_ha']:.0f} ha)", flush=True)
        try:
            output, row = execute(executor, a)
        except KeyboardInterrupt:
            return 130
        if output is not None:
            (FOLDER / f"saida_{a['id']}.json").write_text(json.dumps(output, ensure_ascii=False), encoding="utf-8")
        (FOLDER / f"medicao_{a['id']}.json").write_text(json.dumps(row, ensure_ascii=False, indent=1), encoding="utf-8")
        spent += row["custo_usd"]["cobrado"]
        print(f"  {row['situacao']} em {row['tempo']['total_s']:.0f} s · US$ {row['custo_usd']['cobrado']:.4f}", flush=True)
        if row["situacao"] != "ok":
            print(f"Parei na primeira falha: {row['erro']}")
            break
    text = report(saved())
    (FOLDER / "relatorio.md").write_text(text, encoding="utf-8")
    print("\n" + text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
