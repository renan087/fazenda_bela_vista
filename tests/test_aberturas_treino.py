"""Treino da leitura da abertura da matrícula: cada situação fictícia de tests/aberturas_treino.py tem de sair como o esperado.

Roda só as regras locais. Nos casos "ia" o campo que depende do Haiku não é cobrado aqui (foi conferido com a IA de
verdade no treino); aqui se confere que a IA é chamada e que o que ela devolve passa pelas mesmas regras.
"""

from datetime import date

import pytest

from app.services import certidao_reader as cr
from aberturas_treino import CASOS


def _erros(c: dict, r: dict) -> list[str]:
    e = []
    for k, v in c["esperado"].items():
        if c.get("ia") and not r.get(k if k != "area_ha" else "area_ha") and v:
            continue  # campo que a IA completa
        if k == "area_ha":
            ok = abs((r["area_ha"] or 0) - v) <= 0.01
        elif k == "confrontantes":
            ok = [x["nome"].lower() for x in r["confrontantes"]] == [x.lower() for x in v]
        elif k == "confrontante_metros":
            m = {x["nome"].lower(): x["metros"] for x in r["confrontantes"]}
            ok = all(abs(m.get(n.lower(), -1) - mt) <= 0.1 for n, mt in v.items())
        elif k == "confrontante_mat":
            m = {x["nome"].lower(): x["mat"] for x in r["confrontantes"]}
            ok = all(m.get(n.lower()) == mt for n, mt in v.items())
        elif k == "lados":
            ok = all(t.lower() in (r["lados"].get(l) or "").lower() for l, t in v.items())
        else:
            ok = r.get(k) == v
        if not ok:
            e.append(f"{k}: {r.get(k)!r}, esperado {v!r}")
    av = " | ".join(r["avisos"]).lower()
    e += [f"falta o aviso {t!r}" for t in c.get("avisos_contem", []) if t.lower() not in av]
    return e


@pytest.mark.parametrize("caso", CASOS, ids=[c["id"] for c in CASOS])
def test_abertura_da_matricula(caso):
    r = cr.parse(caso.get("paginas") or [caso["texto"]], today=date(2026, 12, 15))
    assert not _erros(caso, r), f"{caso['o_que']}: {_erros(caso, r)}"


def test_ia_recebe_a_abertura_so_quando_falta_algo_e_ve_os_nomes_de_lugar():
    pedidos = []
    for c in CASOS:
        pg = c.get("paginas") or [c["texto"]]
        antes = len(pedidos)
        cr.fill_with_ai(cr.parse(pg, today=date(2026, 12, 15)), pg, lambda t: pedidos.append(t) or [])
        pediu = len(pedidos) > antes and "### ABERTURA" in pedidos[-1]
        assert pediu == (c["id"].startswith("ia_")), c["id"]
    assert any("Boqueirão dos Anjos" in p for p in pedidos) and any("Rio Verde" in p for p in pedidos)


def test_area_da_ia_passa_pelas_contas_e_nao_sobrescreve():
    c = next(x for x in CASOS if x["id"] == "ia_nome_sem_palavra_chave")
    r = cr.parse([c["texto"]], today=date(2026, 12, 15))
    r["area_ha"] = 0.0
    cr.fill_with_ai(r, [c["texto"]], lambda _t: [{"ref": "ABERTURA", "denominacao": "BOQUEIRÃO DOS ANJOS", "area": "100 tarefas", "municipio": "Outra Cidade - BA"}])
    assert r["denominacao"] == "Boqueirão dos Anjos" and round(r["area_ha"], 2) == 43.56
    assert r["municipio"] == "Serra Azul (BA)"  # já lido pelas regras: a IA não troca
    assert any("tarefa" in a for a in r["avisos"]) and any("A IA leu" in a for a in r["avisos"])
