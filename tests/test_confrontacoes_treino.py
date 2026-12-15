"""Treino das confrontações de certidão georreferenciada: cada memorial fictício de tests/confrontacoes_treino.py tem
de sair com os vizinhos, matrículas, trechos e metros esperados."""

from datetime import date

import pytest

from app.services import certidao_reader as cr
from app.services.certidao_reader import fold
from confrontacoes_treino import CASOS


def _erros(c: dict, r: dict) -> list[str]:
    e, cs = [], r["confrontantes"]
    for k, v in c["esperado"].items():
        if k == "vizinhos":
            if len(cs) != len(v):
                e.append(f"{len(cs)} vizinhos: {[x['nome'] for x in cs]}")
            for i, (esp, g) in enumerate(zip(v, cs)):
                if fold(esp["nome"]) not in fold(g["nome"]):
                    e.append(f"#{i + 1} nome {g['nome']!r}")
                e += [f"#{i + 1} {f} {g[f]!r}" for f in ("mat", "trechos") if f in esp and g[f] != esp[f]]
                if "metros" in esp and abs(g["metros"] - esp["metros"]) > 0.1:
                    e.append(f"#{i + 1} metros {g['metros']}")
        elif k == "n_vizinhos":
            if len(cs) != v:
                e.append(f"{len(cs)} vizinhos")
        elif r.get(k) != v:
            e.append(f"{k} = {r.get(k)!r}")
    av = fold(" | ".join(r["avisos"]))
    e += [f"falta o aviso {t!r}" for t in c.get("avisos_contem", []) if fold(t) not in av]
    e += [f"aviso indevido {t!r}" for t in c.get("avisos_sem", []) if fold(t) in av]
    return e


@pytest.mark.parametrize("caso", CASOS, ids=[c["id"] for c in CASOS])
def test_confrontacoes_georreferenciadas(caso):
    r = cr.parse(caso.get("paginas") or [caso["texto"]], today=date(2026, 12, 15))
    assert not _erros(caso, r), f"{caso['o_que']}: {_erros(caso, r)}"
