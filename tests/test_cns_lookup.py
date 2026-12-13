"""Testes unitários do cadastro local de serventias extrajudiciais (CNJ / CNS)."""
from __future__ import annotations

from app.services import cns_lookup, sigef_lookup


def test_lookup_cns_real_ba_registries():
    planalto = cns_lookup.lookup_cns("00.745-0")
    assert planalto is not None
    assert planalto["cns"] == "00.745-0"
    assert planalto["municipio"] == "Planalto"
    assert planalto["uf"] == "BA"
    assert "Planalto" in planalto["nome"]
    assert "CNS 00.745-0" in planalto["label"]

    carinhanha = cns_lookup.lookup_cns("007898")
    assert carinhanha is not None
    assert carinhanha["cns"] == "00.789-8"
    assert carinhanha["municipio"] == "Carinhanha"
    assert carinhanha["uf"] == "BA"
    assert "Carinhanha" in carinhanha["nome"]

    malhada = cns_lookup.lookup_cns("01.142-9")
    assert malhada is not None
    assert malhada["municipio"] == "Malhada"
    assert malhada["uf"] == "BA"
    assert "Malhada, BA" in malhada["label"]  # nome oficial não cita Malhada, então o label inclui município/UF


def test_lookup_cns_unknown_falls_back_gracefully():
    assert cns_lookup.lookup_cns("99.999-9") is None
    assert cns_lookup.format_registry_list(["99.999-9"]) == "CNS 99.999-9"
    assert cns_lookup.format_registry_list([]) == ""


def test_sigef_group_parcels_resolves_cartorios_list():
    groups = sigef_lookup.group_parcels([
        {
            "parcela_codigo": "eb9e6f42-dbcf-4875-b4e7-1b418928a180",
            "codigo_imovel": "3040260208341",
            "codigo_imovel_formatado": "304.026.020.834-1",
            "registro_matricula": "5.422",
            "registro_cns": "00.789-8",
            "status": "CERTIFICADA",
            "nome_area": "Fazenda Angico/Ribeirinha - Parte 1",
            "area_certificada_ha": 534.46,
            "sobreposicao_ha": 534.48,
            "sobreposicao_pct": 100.0,
            "cobertura_parcela_pct": 100.0,
        }
    ])
    assert groups["dono"]["cartorios"][0]["municipio"] == "Carinhanha"
    assert groups["dono"]["cartorios"][0]["uf"] == "BA"
    assert "Carinhanha" in groups["cadastro"]["cartorio"]
    assert "CNS 00.789-8" in groups["cadastro"]["cartorio"]
