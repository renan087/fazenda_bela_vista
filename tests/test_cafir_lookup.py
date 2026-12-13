"""Testes unitários do índice CAFIR (CIB/NIRF do ITR + situação cadastral via código INCRA)."""
from __future__ import annotations

import json
from pathlib import Path

from app.services import cafir_lookup as cl
from app.services import sigef_lookup


def _make_fixed_line(
    cib: str,
    area_dec: int,
    incra: str,
    nome: str,
    situacao: str = "02",
    uf: str = "BA",
    municipio: str = "CARINHANHA",
    atualizacao: str = "20240913",
    imune: str = "NAO",
    vinculo: str = "1",
) -> str:
    return (
        f"{cib:<8}"
        f"{area_dec:09d}"
        f"{incra:<13}"
        f"{nome:<55}"
        f"{situacao:<2}"
        f"{'SEM INDICACAO':<56}"
        f"{'':<40}"
        f"{uf:<2}"
        f"{municipio:<40}"
        f"{'46445000':<8}"
        f"{atualizacao:<8}"
        f"{imune:<3}"
        f"{vinculo:<1}"
    )


def test_parse_cafir_line_and_format_cib():
    line = _make_fixed_line("23101121", 6655, "3040260208341", "FAZENDA RIBEIRINHA/SAO FRANCISCO")
    assert len(line) == 245
    rec = cl.parse_cafir_line(line)
    assert rec is not None
    assert rec["cib"] == "23101121"
    assert rec["codigo_incra"] == "3040260208341"
    assert rec["area_ha"] == 665.5
    assert rec["nome"] == "FAZENDA RIBEIRINHA/SAO FRANCISCO"
    assert rec["situacao_codigo"] == "02"
    assert rec["atualizacao"] == "2024-09-13"
    assert rec["imune_isento"] is False
    assert rec["vinculo_sncr_codigo"] == "1"
    assert cl.format_cib(rec["cib"]) == "2.310.112-1"

    # Linha sem código INCRA válido deve ser ignorada
    no_incra = _make_fixed_line("23101121", 100, "             ", "SEM INCRA")
    assert cl.parse_cafir_line(no_incra) is None


def test_new_cib_with_letters_is_kept(tmp_path: Path):
    """Registro real (Fazenda Órion, Planalto/BA): as inscrições novas da Receita têm letras."""
    cl.clear_cache()
    rec = cl.parse_cafir_line(_make_fixed_line("2P39A1SE", 593, "9502891627872", "FAZENDA ÓRION", municipio="PLANALTO", atualizacao="20260119"))
    assert rec is not None and rec["cib"] == "2P39A1SE" and rec["area_ha"] == 59.3
    (tmp_path / f"{cl.shard_for_incra('9502891627872')}.tsv.gz").write_bytes(cl.encode_shard_bytes({"9502891627872": rec}))
    assert cl.lookup_by_incra_codes(["950.289.162.787-2"], local_dir=tmp_path)["9502891627872"]["cib_formatado"] == "2P39A1SE"


def test_lookup_by_incra_codes_and_enrich_sigef_with_local_shards(tmp_path: Path):
    cl.clear_cache()
    rec_angico = cl.parse_cafir_line(
        _make_fixed_line("23101121", 6655, "3040260208341", "FAZENDA RIBEIRINHA/SAO FRANCISCO", situacao="02", vinculo="2")
    )
    assert rec_angico is not None
    sh = cl.shard_for_incra("3040260208341")
    (tmp_path / f"{sh}.tsv.gz").write_bytes(cl.encode_shard_bytes({"3040260208341": rec_angico}))
    (tmp_path / "meta.json").write_text(json.dumps({"lote": "D61201", "referencia": "2026-12"}), encoding="utf-8")

    sigef_data = {
        "available": True,
        "status": "encontrado",
        "parcelas": [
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
                "relacao": "correspondente",
            }
        ],
        "ccir_codigos": ["304.026.020.834-1"],
        "matriculas": ["5.422"],
    }

    enriched = cl.enrich_sigef_result(sigef_data, local_dir=tmp_path)
    assert enriched["cib_codigos"] == ["2.310.112-1"]
    assert enriched["cafir_referencia"] == "2026-12"
    cafir = enriched["parcelas"][0]["cafir"]
    assert cafir["cib_formatado"] == "2.310.112-1"
    assert cafir["situacao"] == "Ativo"
    assert cafir["situacao_categoria"] == "ativo"
    assert cafir["vinculo_sncr"] == "Vinculação confirmada"

    grouped = sigef_lookup.with_groups(enriched)
    grupos = grouped.get("grupos") or grouped
    assert grupos["dono"]["cib"] == "2.310.112-1"
    assert grupos["cadastro"]["itr"] == "2.310.112-1"
    assert grupos["cadastro"]["ccir"] == "304.026.020.834-1"


def test_lookup_degrades_gracefully_when_index_missing(tmp_path: Path):
    cl.clear_cache()
    assert cl.lookup_by_incra_codes(["3040260208341"], local_dir=tmp_path) == {}
    data = {"available": True, "status": "encontrado", "parcelas": [{"codigo_imovel": "3040260208341", "sobreposicao_pct": 100.0}]}
    out = cl.enrich_sigef_result(data, local_dir=tmp_path)
    assert out["cib_codigos"] == []
    assert "cafir" not in out["parcelas"][0]
    # índice ausente não pode parecer "imóvel sem inscrição"
    assert sigef_lookup.with_groups(out)["grupos"]["receita_fora"] is True


def test_code_absent_from_a_published_index_is_not_reported_as_unavailable(tmp_path: Path):
    cl.clear_cache()
    code = "3040260208341"
    (tmp_path / f"{cl.shard_for_incra(code)}.tsv.gz").write_bytes(cl.encode_shard_bytes({"9999999999999": {"cib": "11111111"}}))
    out = cl.enrich_sigef_result({"available": True, "cafir_indisponivel": True, "parcelas": [{"codigo_imovel": code, "sobreposicao_pct": 100.0}]}, local_dir=tmp_path)
    assert "cafir_indisponivel" not in out and "receita_fora" not in sigef_lookup.with_groups(out)["grupos"]
