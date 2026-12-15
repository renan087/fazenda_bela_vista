"""Treino do leitor de certidão: cada situação fictícia de tests/certidoes_treino.py tem de sair como o esperado.

Roda só as regras locais (sem IA). Nos casos marcados "ia", o que depende do Haiku (valor, credor, vencimento)
não é cobrado aqui; esses foram conferidos com a IA de verdade no treino, e aqui se confere que eles pedem a IA.
"""

from datetime import date

import pytest

from app.services import certidao_reader as cr
from certidoes_treino import CASOS, HOJE

DA_IA = ("valor", "credor", "vencimento", "data")


def _erros(c: dict, r: dict) -> list[str]:
    erros = []
    on = {o["ref"]: o for o in r["onus"]}
    for ref, esp in c["esperado"].items():
        o = on.get(ref)
        if not o:
            erros.append(f"{ref} não virou ônus")
            continue
        for k, v in esp.items():
            if c.get("ia") and any(k.startswith(x) for x in DA_IA):
                continue
            got = o.get(k)
            if k == "credor_vazio":
                ok = not o.get("credor")
            elif k == "vencimento_ano":
                ok = (o.get("vencimento") or "")[-4:] == str(v)
            elif k == "baixa":
                ok = not got if v == "" else (got or "").startswith(v)
            elif k in ("cedula", "credor"):
                ok = v.lower() in (got or "").lower()
            else:
                ok = got == v
            if not ok:
                erros.append(f"{ref}.{k} = {got!r}, esperado {v!r}")
    for ref in c.get("sem", []):
        if ref in on:
            erros.append(f"{ref} virou ônus ({on[ref]['tipo']})")
    avisos = " | ".join(r["avisos"])
    erros += [f"falta o aviso {t!r}" for t in c.get("avisos_contem", []) if t not in avisos]
    erros += [f"aviso indevido {t!r}" for t in c.get("avisos_sem", []) if t in avisos]
    if "fecho_ok" in c:
        fc = cr.fecho_check(r)
        if not fc or fc["ok"] != c["fecho_ok"]:
            erros.append(f"fecho: {fc}")
    return erros


@pytest.mark.parametrize("caso", CASOS, ids=[c["id"] for c in CASOS])
def test_situacao_de_certidao(caso):
    r = cr.parse([caso["texto"]], today=date(*HOJE))
    assert not _erros(caso, r), f"{caso['o_que']}: {_erros(caso, r)}"


def test_ia_so_e_chamada_quando_falta_algo():
    pedidos = []

    def falso(trecho):
        pedidos.append(trecho)
        return []

    for c in CASOS:
        antes = len(pedidos)
        cr.fill_with_ai(cr.parse([c["texto"]], today=date(*HOJE)), [c["texto"]], falso)
        if c["id"].startswith("ia_") and c["id"] not in ("ia_sem_vencimento_nao_inventa", "ia_credor_pessoa_nao_inventa"):
            assert len(pedidos) > antes, f"{c['id']} devia pedir a IA"
    assert all("Pedro Exemplo" not in p and "123.456.789-09" not in p for p in pedidos)  # dados pessoais escondidos


def test_ia_nao_grava_o_vencimento_como_data_da_cedula():
    c = next(x for x in CASOS if x["id"] == "prestacao_unica")
    r = cr.parse([c["texto"]], today=date(*HOJE))
    cr.fill_with_ai(r, [c["texto"]], lambda _t: [{"ref": "R-2", "data": "01/12/2030", "vencimento": "01/12/2030", "cedula": "Escritura"}])
    assert r["onus"][0]["data"] == "" and r["onus"][0]["vencimento"] == "01/12/2030"
