"""Testes abrangentes da leitura automática de laudos de análise de solo."""
from __future__ import annotations

import asyncio
import io
import json
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest
from PIL import Image
from reportlab.pdfgen import canvas
from sqlalchemy import event
from sqlalchemy.orm import sessionmaker
from starlette.datastructures import FormData, UploadFile

from app.core.config import Settings
from app.models import Plot, SoilAnalysis, SoilReportImport
from app.services.agronomy.soil import read_soil
from app.services.soil_import import (
    ExtractedMeasurement,
    ExtractedReport,
    ExtractedSample,
    UploadedReportFile,
    detect_merge_suggestions,
    extract_pdf_locally,
    merge_chemical_and_physical,
    normalize_sample,
    prepare_image_for_vision,
    process_soil_report_batch,
    redact_pii,
)
from app.services.soil_import.ai_client import AiExtractionResult, interpret_soil_document
from app.services.soil_page import build_soil_page
from tests.test_coffee_sales import env  # noqa: F401


def _make_pdf_bytes(lines: list[tuple[int, int, str]]) -> bytes:
    buf = io.BytesIO()
    c = canvas.Canvas(buf)
    for x, y, text in lines:
        c.drawString(x, y, text)
    c.save()
    return buf.getvalue()


def _make_image_pdf_bytes() -> bytes:
    """Cria um PDF contendo apenas uma imagem rasterizada (simulando laudo escaneado)."""
    img_buf = io.BytesIO()
    Image.new("RGB", (300, 200), (245, 245, 245)).save(img_buf, format="JPEG")
    img_buf.seek(0)
    from reportlab.lib.utils import ImageReader

    buf = io.BytesIO()
    c = canvas.Canvas(buf)
    c.drawImage(ImageReader(img_buf), 40, 400, width=300, height=200)
    c.save()
    return buf.getvalue()


def _make_jpeg_bytes(w: int = 800, h: int = 600) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (w, h), (240, 244, 238)).save(buf, format="JPEG")
    return buf.getvalue()


def _labsolos_chem_report() -> ExtractedReport:
    """Representa fielmente o laudo químico LabSoloS UESB (468-E) anexado."""
    return ExtractedReport(
        document_type="chemical",
        laboratory_name="LabSoloS - UESB",
        property_name="Faz. Bela Vista",
        municipality="Planalto-BA",
        delivery_date="2025-11-07",
        report_date="2025-11-17",
        overall_confidence="high",
        samples=[
            ExtractedSample(
                sample_code="468-E",
                cross_reference_codes=["1626-F"],
                sample_label="468E",
                analysis_type="chemical",
                delivery_date="2025-11-07",
                report_date="2025-11-17",
                measurements=[
                    ExtractedMeasurement(parameter="ph_water", raw_label="pH H2O", raw_value="5,2", numeric_value=5.2, raw_unit="", extraction_method="H2O", source_reference="Pág. 1 · 468E · pH"),
                    ExtractedMeasurement(parameter="phosphorus", raw_label="P", raw_value="0,00", numeric_value=0.0, raw_unit="mg dm-3", extraction_method="Mehlich", source_reference="Pág. 1 · 468E · P"),
                    ExtractedMeasurement(parameter="potassium", raw_label="K+", raw_value="0,17", numeric_value=0.17, raw_unit="cmolc dm-3", extraction_method="Mehlich", source_reference="Pág. 1 · 468E · K+"),
                    ExtractedMeasurement(parameter="calcium", raw_label="Ca++", raw_value="0,9", numeric_value=0.9, raw_unit="cmolc dm-3", extraction_method="KCl 1 mol L-1", source_reference="Pág. 1 · 468E · Ca++"),
                    ExtractedMeasurement(parameter="magnesium", raw_label="Mg++", raw_value="0,5", numeric_value=0.5, raw_unit="cmolc dm-3", extraction_method="KCl 1 mol L-1", source_reference="Pág. 1 · 468E · Mg++"),
                    ExtractedMeasurement(parameter="aluminum", raw_label="Al+++", raw_value="0,4", numeric_value=0.4, raw_unit="cmolc dm-3", extraction_method="KCl 1 mol L-1", source_reference="Pág. 1 · 468E · Al+++"),
                    ExtractedMeasurement(parameter="h_only", raw_label="H+", raw_value="2,7", numeric_value=2.7, raw_unit="cmolc dm-3", extraction_method="CaCl2 0,01 mol L-1 e SMP", source_reference="Pág. 1 · 468E · H+"),
                    ExtractedMeasurement(parameter="sodium", raw_label="Na+", raw_value="0,02", numeric_value=0.02, raw_unit="cmolc dm-3", extraction_method="Mehlich", source_reference="Pág. 1 · 468E · Na+"),
                    ExtractedMeasurement(parameter="sb", raw_label="S.B.", raw_value="1,5", numeric_value=1.5, raw_unit="cmolc dm-3", source_reference="Pág. 1 · 468E · S.B."),
                    ExtractedMeasurement(parameter="t_effective", raw_label="t", raw_value="1,8", numeric_value=1.8, raw_unit="cmolc dm-3", source_reference="Pág. 1 · 468E · t"),
                    ExtractedMeasurement(parameter="ctc", raw_label="T", raw_value="4,6", numeric_value=4.6, raw_unit="cmolc dm-3", source_reference="Pág. 1 · 468E · T"),
                    ExtractedMeasurement(parameter="base_saturation", raw_label="V", raw_value="33", numeric_value=33.0, raw_unit="%", source_reference="Pág. 1 · 468E · V"),
                    ExtractedMeasurement(parameter="m_saturation", raw_label="m", raw_value="19", numeric_value=19.0, raw_unit="%", source_reference="Pág. 1 · 468E · m"),
                    ExtractedMeasurement(parameter="pst", raw_label="PST", raw_value="0", numeric_value=0.0, raw_unit="%", source_reference="Pág. 1 · 468E · PST"),
                    ExtractedMeasurement(parameter="organic_carbon", raw_label="C.O.", raw_value="9,8", numeric_value=9.8, raw_unit="g dm-3", source_reference="Pág. 1 · 468E · C.O."),
                    ExtractedMeasurement(parameter="organic_matter", raw_label="M.O.", raw_value="16,9", numeric_value=16.9, raw_unit="g dm-3", source_reference="Pág. 1 · 468E · M.O."),
                    # Traço '-' nunca deve virar zero!
                    ExtractedMeasurement(parameter="boron", raw_label="B", raw_value="-", numeric_value=None, raw_unit="mg dm-3", source_reference="Pág. 1 · 468E · B"),
                ],
            )
        ],
    )


def _labsolos_phys_report() -> ExtractedReport:
    """Representa fielmente o laudo granulométrico LabSoloS UESB (1626-F) anexado."""
    return ExtractedReport(
        document_type="granulometric",
        laboratory_name="LabSoloS - UESB",
        property_name="Faz. Bela Vista",
        municipality="Planalto-BA",
        collection_date="2025-11-07",
        report_date="2025-11-17",
        overall_confidence="high",
        samples=[
            ExtractedSample(
                sample_code="1626-F",
                cross_reference_codes=["468-E"],
                sample_label="1626F",
                analysis_type="granulometric",
                collection_date="2025-11-07",
                report_date="2025-11-17",
                textural_class="Franco Argilo Arenosa",
                granulometry_method="Método da Pipeta",
                measurements=[
                    ExtractedMeasurement(parameter="calhaus", raw_label="Calhaus", raw_value="0", numeric_value=0.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="cascalho", raw_label="Cascalho", raw_value="0", numeric_value=0.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="terra_fina", raw_label="Terra fina", raw_value="100", numeric_value=100.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="sand_coarse", raw_label="Areia grossa", raw_value="385", numeric_value=385.0, raw_unit="g kg-1", source_reference="Pág. 1 · 1626F · Areia grossa"),
                    ExtractedMeasurement(parameter="sand_fine", raw_label="Areia fina", raw_value="240", numeric_value=240.0, raw_unit="g kg-1", source_reference="Pág. 1 · 1626F · Areia fina"),
                    ExtractedMeasurement(parameter="silt", raw_label="Silte", raw_value="60", numeric_value=60.0, raw_unit="g kg-1", source_reference="Pág. 1 · 1626F · Silte"),
                    ExtractedMeasurement(parameter="clay", raw_label="Argila", raw_value="315", numeric_value=315.0, raw_unit="g kg-1", source_reference="Pág. 1 · 1626F · Argila"),
                ],
            )
        ],
    )


def test_extracao_local_pdf_e_protecao_pii():
    pdf_bytes = _make_pdf_bytes([
        (40, 780, "Universidade Estadual do Sudoeste da Bahia - LabSoloS"),
        (40, 760, "Fone: 77 3424-8635 | E-mail: labsolos@uesb.edu.br"),
        (40, 740, "RESULTADO DE ANALISE QUIMICA DE SOLO"),
        (40, 715, "Amostras: 468-E (1626-F)"),
        (40, 700, "Proprietario: Renan Terra Castro Correia"),
        (40, 685, "Propriedade: Faz. Bela Vista   CPF: 123.456.789-00"),
        (40, 650, "Codigo   pH H2O   P mg/dm3   K+ cmolc/dm3   Ca++   Mg++   Al+++   H+   T   V%   M.O. g/dm3"),
        (40, 630, "468E     5,2      0,00       0,17           0,9    0,5    0,4     2,7  4,6 33   16,9"),
    ])
    res = extract_pdf_locally(pdf_bytes)
    assert res.text_sufficient is True
    assert res.page_count == 1
    assert "468E" in res.full_text and "16,9" in res.full_text

    redacted, masked_count = redact_pii(res.full_text)
    assert masked_count >= 3
    assert "Renan Terra Castro Correia" not in redacted
    assert "123.456.789-00" not in redacted
    assert "labsolos@uesb.edu.br" not in redacted
    assert "Faz. Bela Vista" in redacted
    assert "468-E (1626-F)" in redacted

    # PDF escaneado (só imagem) deve sinalizar fallback multimodal
    scanned_pdf = _make_image_pdf_bytes()
    scanned_res = extract_pdf_locally(scanned_pdf)
    assert scanned_res.text_sufficient is False
    assert scanned_res.has_scanned_pages is True


def test_preprocessamento_imagens_diferentes_qualidades():
    big = _make_jpeg_bytes(3200, 2400)
    prep = prepare_image_for_vision(big, "image/jpeg")
    assert max(prep.width, prep.height) <= 2048
    assert prep.warnings == []

    tiny = _make_jpeg_bytes(100, 120)
    prep_tiny = prepare_image_for_vision(tiny, "image/jpeg")
    assert len(prep_tiny.warnings) == 1

    with pytest.raises(ValueError):
        prepare_image_for_vision(b"nao-e-imagem", "image/jpeg")


def test_normalizacao_labsolos_quimico_fisico_e_associacao():
    chem_rep = _labsolos_chem_report()
    phys_rep = _labsolos_phys_report()

    chem = normalize_sample(
        chem_rep.samples[0],
        report=chem_rep,
        source_import_id=10,
        source_filename="laudo_quimico.pdf",
        sample_index=1,
    )
    # P = 0,00 explícito preservado; traço '-' em Boro ignorado (nunca 0!)
    assert chem["values"]["phosphorus"] == 0.0
    assert "boron" not in chem["values"]
    # K em cmolc/dm³ preservado sem conversão destrutiva
    assert chem["values"]["potassium"] == 0.17
    assert chem["units"]["potassium"] == "cmolc/dm³"
    # H+ (2,7) + Al (0,4) calculado deterministicamente pelo backend -> H+Al = 3,1 cmolc/dm³
    assert chem["values"]["h_al"] == pytest.approx(3.1)
    assert chem["field_meta"]["h_al"]["derived"] is True
    assert chem["field_meta"]["h_al"]["alert_level"] == "warn"
    # CTC efetiva (t) e CTC pH 7 (T) separadas e consistentes
    assert chem["values"]["t_effective"] == 1.8
    assert chem["values"]["ctc"] == 4.6
    assert chem["methods"]["ph"] == "Água"
    assert chem["methods"]["phosphorus"] == "Mehlich-1"
    assert chem["methods"]["cations"] == "KCl"
    assert chem["methods"]["acidity"] == "CaCl₂ / SMP"
    # Nenhuma divergência matemática crítica nos valores reais do LabSoloS
    assert all(i["level"] != "error" for i in chem["issues"])

    phys = normalize_sample(
        phys_rep.samples[0],
        report=phys_rep,
        source_import_id=11,
        source_filename="laudo_granulometrico.pdf",
        sample_index=1,
    )
    assert phys["values"]["clay"] == 315.0
    assert phys["units"]["clay"] == "g/kg"
    # Areia total calculada deterministicamente: 385 + 240 = 625 g/kg
    assert phys["values"]["sand_total"] == 625.0
    assert phys["textural_class"] == "Franco Argilo Arenosa"
    assert phys["methods"]["granulometry"] == "Pipeta"
    assert all(i["level"] != "error" for i in phys["issues"])

    # Associação automática por referência cruzada 468-E <-> 1626-F
    suggestions = detect_merge_suggestions([chem, phys])
    assert len(suggestions) == 1
    assert suggestions[0]["confidence"] == "high"
    assert suggestions[0]["score"] >= 0.95

    merged = merge_chemical_and_physical(chem, phys)
    assert merged["analysis_type"] == "mixed"
    assert merged["values"]["ph"] == 5.2
    assert merged["values"]["clay"] == 315.0
    assert merged["values"]["sand_total"] == 625.0
    assert merged["textural_class"] == "Franco Argilo Arenosa"
    assert merged["collection_date"] == "2025-11-07"
    assert merged["source_import_ids"] == [10, 11]


def test_padrao_iac_mmolc_multiplas_profundidades_ld_e_inconsistencias():
    plots = [{"id": 1, "name": "Talhão 01"}, {"id": 2, "name": "Talhão 02"}]
    rep = ExtractedReport(
        document_type="mixed",
        laboratory_name="Instituto Agronômico (IAC)",
        collection_date="2026-04-10",
        samples=[
            ExtractedSample(
                sample_code="A-01",
                sample_label="Talhão 01 0-20",
                raw_depth="0-20 cm",
                analysis_type="chemical",
                measurements=[
                    ExtractedMeasurement(parameter="ph_cacl2", raw_label="pH CaCl2", raw_value="4,8", numeric_value=4.8, extraction_method="CaCl2"),
                    ExtractedMeasurement(parameter="phosphorus", raw_label="P-Resina", raw_value="18", numeric_value=18.0, raw_unit="mg/dm3", extraction_method="Resina"),
                    ExtractedMeasurement(parameter="potassium", raw_label="K", raw_value="3,1", numeric_value=3.1, raw_unit="mmolc/dm3", extraction_method="Resina"),
                    ExtractedMeasurement(parameter="calcium", raw_label="Ca", raw_value="28", numeric_value=28.0, raw_unit="mmolc/dm3"),
                    ExtractedMeasurement(parameter="magnesium", raw_label="Mg", raw_value="11", numeric_value=11.0, raw_unit="mmolc/dm3"),
                    ExtractedMeasurement(parameter="h_al", raw_label="H+Al", raw_value="42", numeric_value=42.0, raw_unit="mmolc/dm3"),
                    ExtractedMeasurement(parameter="ctc", raw_label="CTC", raw_value="84,1", numeric_value=84.1, raw_unit="mmolc/dm3"),
                    ExtractedMeasurement(parameter="base_saturation", raw_label="V%", raw_value="50", numeric_value=50.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="boron", raw_label="B", raw_value="< 0,10", numeric_value=None, below_detection_limit=True, raw_unit="mg/dm3"),
                ],
            ),
            ExtractedSample(
                sample_code="A-02",
                sample_label="Talhão 02 20-40",
                raw_depth="20 a 40 cm",
                analysis_type="mixed",
                measurements=[
                    # Inconsistências deliberadas: t > T, V% errado e soma granulométrica = 130%
                    ExtractedMeasurement(parameter="calcium", raw_label="Ca", raw_value="2,0", numeric_value=2.0, raw_unit="cmolc/dm3"),
                    ExtractedMeasurement(parameter="magnesium", raw_label="Mg", raw_value="1,0", numeric_value=1.0, raw_unit="cmolc/dm3"),
                    ExtractedMeasurement(parameter="potassium", raw_label="K", raw_value="100", numeric_value=100.0, raw_unit="mg/dm3"),
                    ExtractedMeasurement(parameter="h_al", raw_label="H+Al", raw_value="3,0", numeric_value=3.0, raw_unit="cmolc/dm3"),
                    ExtractedMeasurement(parameter="t_effective", raw_label="t", raw_value="9,0", numeric_value=9.0, raw_unit="cmolc/dm3"),
                    ExtractedMeasurement(parameter="ctc", raw_label="T", raw_value="6,2", numeric_value=6.2, raw_unit="cmolc/dm3"),
                    ExtractedMeasurement(parameter="base_saturation", raw_label="V%", raw_value="85", numeric_value=85.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="clay", raw_label="Argila", raw_value="60", numeric_value=60.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="silt", raw_label="Silte", raw_value="30", numeric_value=30.0, raw_unit="%"),
                    ExtractedMeasurement(parameter="sand_total", raw_label="Areia", raw_value="40", numeric_value=40.0, raw_unit="%"),
                ],
            ),
        ],
    )
    s1 = normalize_sample(rep.samples[0], report=rep, source_import_id=1, source_filename="iac.pdf", sample_index=1, plots=plots)
    assert s1["suggested_plot_id"] == 1
    assert s1["depth_from_cm"] == 0.0 and s1["depth_to_cm"] == 20.0
    assert s1["methods"]["ph"] == "CaCl₂"
    assert s1["methods"]["phosphorus"] == "Resina"
    assert s1["units"]["calcium"] == "mmolc/dm³"
    assert "boron" not in s1["values"]
    assert s1["below_detection_limits"]["boron"] == "< 0,10"
    assert s1["field_meta"]["boron"]["below_detection_limit"] is True

    s2 = normalize_sample(rep.samples[1], report=rep, source_import_id=1, source_filename="iac.pdf", sample_index=2, plots=plots)
    assert s2["suggested_plot_id"] == 2
    assert s2["depth_from_cm"] == 20.0 and s2["depth_to_cm"] == 40.0
    assert s2["field_meta"]["ctc"]["alert_level"] == "error"
    assert s2["field_meta"]["base_saturation"]["alert_level"] == "error"
    assert s2["field_meta"]["clay"]["alert_level"] == "error"


def test_escalonamento_modelo_economico_para_avancado(monkeypatch):
    calls = []

    def fake_openai(*, model, mode, **_kwargs):
        calls.append((model, mode))
        if model == "gpt-4o-mini":
            return ExtractedReport(document_type="chemical", overall_confidence="low", samples=[]), 500, 120
        return _labsolos_chem_report(), 900, 350

    monkeypatch.setattr("app.services.soil_import.ai_client._call_openai", fake_openai)
    cfg = Settings(openai_api_key="sk-test-fake", soil_import_provider="openai", soil_import_fast_model="gpt-4o-mini", soil_import_strong_model="gpt-4o")
    res = interpret_soil_document(
        filename="laudo.pdf",
        mode="local_text",
        text_content="pH 5,2 P 0,00 K 0,17",
        pdf_bytes=b"%PDF-1.4 fake",
        settings=cfg,
    )
    assert calls == [("gpt-4o-mini", "local_text"), ("gpt-4o", "multimodal_vision")]
    assert res.escalated is True
    assert res.model == "gpt-4o"
    assert res.estimated_cost_usd > 0


def test_chamada_anthropic_respeita_assinatura_real_do_sdk(monkeypatch):
    """Garante que _call_anthropic passa apenas argumentos aceitos pelo SDK anthropic instalado."""
    import inspect
    import anthropic
    from app.services.soil_import.ai_client import _call_anthropic

    real_sig = inspect.signature(anthropic.Anthropic(api_key="sk-ant-test").messages.create)
    captured = {}

    class FakeMessages:
        def create(self, **kwargs):
            # Valida contra a assinatura real do SDK instalado (captura args removidos como temperature)
            real_sig.bind(**kwargs)
            captured.update(kwargs)
            block = SimpleNamespace(
                type="tool_use",
                name="registrar_leitura_laudo",
                input=_labsolos_chem_report().model_dump(),
            )
            return SimpleNamespace(
                content=[block],
                usage=SimpleNamespace(input_tokens=400, output_tokens=180),
            )

    class FakeClient:
        def __init__(self, **_kwargs):
            self.messages = FakeMessages()
            self.beta = SimpleNamespace(messages=FakeMessages())

    monkeypatch.setattr(anthropic, "Anthropic", FakeClient)
    rep, pt, ct = _call_anthropic(
        api_key="sk-ant-test",
        model="claude-haiku-4-5",
        filename="laudo.pdf",
        mode="local_text",
        text_content="pH H2O 5,2 P 0,00 K+ 0,17",
    )
    assert "temperature" not in captured
    assert rep.laboratory_name == "LabSoloS - UESB"
    assert pt == 400 and ct == 180


def test_cache_deduplicacao_cota_e_fluxo_http_completo(env, monkeypatch):
    r = env.routes
    farm_id = env.scope["active_farm_id"]
    plot = env.db.query(Plot).filter(Plot.farm_id == farm_id).first()
    session_factory = sessionmaker(bind=env.db.get_bind())
    active_transactions = set()

    event.listen(session_factory, "after_transaction_create", lambda db, tx: active_transactions.add(tx))
    event.listen(session_factory, "after_transaction_end", lambda db, tx: active_transactions.remove(tx))

    ai_calls = []

    def fake_interpret(*, filename, mode, **_kwargs):
        assert not active_transactions
        ai_calls.append((filename, mode))
        rep = _labsolos_phys_report() if "granulo" in filename else _labsolos_chem_report()
        return AiExtractionResult(
            report=rep,
            provider="openai",
            model="gpt-4o-mini",
            extraction_mode=mode,
            escalated=False,
            prompt_tokens=600,
            completion_tokens=220,
            estimated_cost_usd=0.000222,
        )

    monkeypatch.setattr("app.services.soil_import.service.interpret_soil_document", fake_interpret)

    chem_pdf = _make_pdf_bytes([
        (40, 760, "RESULTADO DE ANALISE QUIMICA DE SOLO - LabSoloS UESB"),
        (40, 740, "Amostras: 468-E (1626-F)  Propriedade: Faz. Bela Vista"),
        (40, 700, "pH H2O  P mg/dm3  K+ cmolc/dm3  Ca++  Mg++  Al+++  H+  T  V%  M.O. g/dm3"),
        (40, 680, "468E  5,2  0,00  0,17  0,9  0,5  0,4  2,7  4,6  33  16,9"),
    ])
    phys_pdf = _make_pdf_bytes([
        (40, 760, "RESULTADO DE ANALISE GRANULOMETRICA DE SOLO - LabSoloS UESB"),
        (40, 740, "Amostra: 1626-F (468-E)  Metodo da Pipeta  g/kg de T.F.S.A."),
        (40, 700, "Codigo  Areia grossa  Areia fina  Silte  Argila  Classe Textural"),
        (40, 680, "1626F  385  240  60  315  Franco Argilo Arenosa"),
    ])

    async def stream_inline(events):
        for item in events:
            yield item

    monkeypatch.setattr(r, "SessionLocal", session_factory)
    # A base SQLite em memória do fixture pertence à thread deste teste.
    monkeypatch.setattr(r, "iterate_in_threadpool", stream_inline)
    request = env.request("/analise-solo/importar-laudos", [
        ("stream", "1"),
        ("files", UploadFile(io.BytesIO(chem_pdf), filename="quimico_468e.pdf")),
        ("files", UploadFile(io.BytesIO(phys_pdf), filename="granulo_1626f.pdf")),
    ])

    async def read_stream():
        response = await r.import_soil_reports_action(request, db=env.db, user=env.user)
        assert not env.db.in_transaction()
        events = []
        async for line in response.body_iterator:
            assert not active_transactions
            events.append(json.loads(line))
        return events

    events = asyncio.run(read_stream())
    stages = [e["code"] for e in events if e["type"] == "stage"]
    assert "validating" in stages and "extracting" in stages and "interpreting" in stages and "matching" in stages
    result = events[-1]
    assert result["type"] == "result" and result["ok"] is True
    assert len(result["samples"]) == 2
    assert len(result["merge_suggestions"]) == 1
    assert len(ai_calls) == 2

    # Reenviar o mesmo arquivo deve reutilizar cache (sem chamar IA de novo!)
    events_cached = list(process_soil_report_batch(
        session_factory,
        farm_id=farm_id,
        organization_id=env.scope["active_farm"].organization_id,
        user_id=env.user.id,
        files=[UploadedReportFile("quimico_468e.pdf", "application/pdf", chem_pdf)],
        plots=[{"id": plot.id, "name": plot.name}],
    ))
    assert len(ai_calls) == 2
    assert events_cached[-1]["documents"][0]["extraction_mode"] == "cached"

    # Controle de cota horária
    tight_cfg = Settings(soil_import_max_per_hour=2, soil_import_max_per_day=10)
    other_pdf = _make_pdf_bytes([
        (40, 760, "ANALISE DE SOLO - Outro laboratorio - pH H2O 5,5 Ca 2,1 Mg 0,9 K 120 mg/dm3 CTC 8,2 V% 55"),
    ])
    quota_events = list(process_soil_report_batch(
        session_factory,
        farm_id=farm_id,
        organization_id=env.scope["active_farm"].organization_id,
        user_id=env.user.id,
        files=[UploadedReportFile("outro.pdf", "application/pdf", other_pdf)],
        plots=[{"id": plot.id, "name": plot.name}],
        settings=tight_cfg,
    ))
    assert quota_events[-1]["type"] == "error"
    assert "Limite" in quota_events[-1]["error"]

    # Endpoint de visualização do documento original (com isolamento por fazenda)
    monkeypatch.setattr(r, "_global_scope_context", lambda *args: {**env.scope, "context_farms": [env.scope["active_farm"]]})
    imp_id = result["documents"][0]["import_id"]
    file_resp = r.soil_report_import_file_view(imp_id, env.request(f"/analise-solo/importacoes/{imp_id}/arquivo"), db=env.db, user=env.user)
    assert file_resp.status_code == 200
    assert file_resp.media_type == "application/pdf"
    assert file_resp.body == chem_pdf

    # Nome com acento decomposto (como o macOS envia) não pode gerar erro 500
    import unicodedata
    from app.models.soil_report_import import SoilReportImport as _SRI
    row = env.db.query(_SRI).get(imp_id)
    original_name = row.filename
    row.filename = unicodedata.normalize("NFD", "468-E análise química .pdf")
    env.db.commit()
    accent_resp = r.soil_report_import_file_view(imp_id, env.request(f"/analise-solo/importacoes/{imp_id}/arquivo"), db=env.db, user=env.user)
    assert accent_resp.status_code == 200
    accent_resp.headers["content-disposition"].encode("latin-1")
    row.filename = original_name
    env.db.commit()

    # Outro tenant/fazenda não pode baixar o arquivo
    monkeypatch.setattr(r, "_global_scope_context", lambda *args: {**env.scope, "context_farms": []})
    denied_resp = r.soil_report_import_file_view(imp_id, env.request(f"/analise-solo/importacoes/{imp_id}/arquivo"), db=env.db, user=env.user)
    assert denied_resp.status_code == 404

    # Confirmação e salvamento em lote da amostra mesclada (sem recomendação durante importação!)
    monkeypatch.setattr(r, "_global_scope_context", lambda *args: {**env.scope, "context_farms": [env.scope["active_farm"]]})

    async def run_inline(func):
        return func()

    monkeypatch.setattr(r, "run_in_threadpool", run_inline)
    rec_called = []
    monkeypatch.setattr(r, "_apply_soil_ai_recommendation", lambda repo, a, u: rec_called.append(a.id) or a)

    merged_sample = merge_chemical_and_physical(result["samples"][0], result["samples"][1])
    confirm_payload = [{
        "plot_id": plot.id,
        "laboratory": merged_sample["laboratory"],
        "analysis_date": merged_sample["collection_date"],
        "collection_date": merged_sample["collection_date"],
        "report_date": merged_sample["report_date"],
        "depth_from": 0,
        "depth_to": 20,
        "sample_code": merged_sample["sample_code"],
        "textural_class": merged_sample["textural_class"],
        "observations": merged_sample["notes"],
        "values": merged_sample["values"],
        "units": merged_sample["units"],
        "methods": merged_sample["methods"],
        "below_detection_limits": merged_sample["below_detection_limits"],
        "source_import_ids": merged_sample["source_import_ids"],
    }]
    req = env.request("/analise-solo/importar-laudos/confirmar")

    async def confirm_form():
        return FormData([
            ("csrf_token", "x"),
            ("samples_json", json.dumps(confirm_payload)),
            ("generate_recommendation", "0"),
        ])

    req.form = confirm_form
    monkeypatch.setattr(r, "validate_csrf", lambda *args: None)
    confirm_resp = asyncio.run(r.confirm_soil_reports_import_action(req, db=env.db, user=env.user))
    assert confirm_resp.status_code == 200
    body = json.loads(confirm_resp.body.decode())
    assert body["ok"] is True and body["created_count"] == 1
    assert rec_called == []

    saved = env.db.query(SoilAnalysis).one()
    assert saved.pdf_filename == "quimico_468e.pdf"
    assert saved.pdf_data == chem_pdf
    assert float(saved.potassium) == pytest.approx(0.17)
    assert float(saved.h_al) == pytest.approx(3.1)
    reading = read_soil(saved)
    assert reading.values["potassium"] == pytest.approx(0.17 * 391.0)
    assert reading.values["clay"] == pytest.approx(31.5)  # 315 g/kg -> 31.5% no motor agronômico!

    # Verificar exibição na página de Análise de solo (granulometria + classe textural + UI de importação)
    page = build_soil_page(analyses=[saved], plots=[plot], today=date(2026, 11, 28), allowed_pages=set())
    extra_labels = {item["l"]: item["v"] for item in page["details"][str(plot.id)]["extra"]}
    assert extra_labels["Classe textural"] == "Franco Argilo Arenosa"
    assert "625" in extra_labels["Areia total"]
    assert "32 %" in extra_labels["Argila"]

    # Testar rota HTTP POST /analise-solo/importar-laudos (streaming NDJSON e JSON)
    stream_req = env.request("/analise-solo/importar-laudos")

    async def stream_form():
        return FormData([
            ("csrf_token", "x"),
            ("stream", "1"),
            ("files", UploadFile(filename="quimico_468e.pdf", file=io.BytesIO(chem_pdf), headers={"content-type": "application/pdf"})),
        ])

    stream_req.form = stream_form
    stream_resp = asyncio.run(r.import_soil_reports_action(stream_req, db=env.db, user=env.user))
    assert stream_resp.status_code == 200
    assert "application/x-ndjson" in (stream_resp.media_type or "")

    async def collect_stream():
        chunks = []
        async for chunk in stream_resp.body_iterator:
            chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)
        return "".join(chunks)

    ndjson_lines = [json.loads(line) for line in asyncio.run(collect_stream()).splitlines() if line.strip()]
    assert any(ev.get("type") == "stage" for ev in ndjson_lines)
    assert ndjson_lines[-1]["type"] == "result" and ndjson_lines[-1]["ok"] is True

    monkeypatch.setattr(r, "_soil_ai_allowed_pages", lambda db, user: set())
    html = r.soil_analysis_page(env.request("/analise-solo"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Ler laudo (PDF/foto)" in html
    assert "data-soi-root" in html
    assert "Ler laudo pela foto ou PDF (Pezinho)" not in html


@pytest.mark.parametrize("raw_unit", ["g kg⁻¹", "( g kg de T.F.S.A. )", "-1 g kg", None])
def test_granulometria_labsolos_reconhece_g_kg_mesmo_com_unidade_quebrada(raw_unit):
    """O PDF físico do LabSoloS separa o "-1" de "g kg"; a argila 315 não pode virar 315 %."""
    rep = _labsolos_phys_report()
    for m in rep.samples[0].measurements:
        m.raw_unit = raw_unit
    phys = normalize_sample(rep.samples[0], report=rep, source_import_id=1, source_filename="fisica.pdf", sample_index=1)
    assert phys["values"]["clay"] == 315.0
    assert all(phys["units"][k] == "g/kg" for k in ("clay", "silt", "sand_total", "sand_coarse", "sand_fine"))
    assert not [i for i in phys["issues"] if "longe de 100%" in i["message"] or "fora da faixa" in i["message"]]


def test_ai_models_defaults_prices_and_parameters():
    from app.services import ai_models

    assert ai_models.estimate_cost("gpt-6-luna", 1_000_000, 1_000_000) == 0.60
    assert ai_models.rates("gpt-4o-mini-2024-07-18") == (0.15, 0.60) and ai_models.rates("gpt-4o") == (2.50, 10.00)
    assert ai_models.rates("claude-opus-5-5") == (4.00, 20.00)
    assert ai_models.openai_sampling("gpt-4o-mini", tools=False, temperature=0.0) == {"temperature": 0.0}
    assert ai_models.openai_sampling("gpt-6.1-terra", tools=False, temperature=0.0) == {}
    assert ai_models.openai_sampling("gpt-6.1-terra", tools=True, temperature=0.2) == {"reasoning_effort": "none"}
    assert ai_models.openai_sampling("gpt-6.2-sol", tools=True, temperature=0.2) == {"reasoning_effort": "low"}
    assert ai_models.anthropic_tool_choice("claude-haiku-5-5", "x") == {"type": "tool", "name": "x"}
    assert ai_models.anthropic_tool_choice("claude-opus-5-5", "x") == {"type": "auto"}
    assert ai_models.anthropic_tool_choice("claude-sonnet-5-5", "x") == {"type": "auto"}
    for retired in ("gpt-5", "gpt-5-mini", "whisper-1", "claude-sonnet-4-5"):
        assert retired not in (ai_models.OPENAI_ASSISTANT_DEFAULT, ai_models.OPENAI_RECOMMENDATION_DEFAULT,
                               ai_models.OPENAI_FAST_DEFAULT, ai_models.OPENAI_STRONG_DEFAULT,
                               ai_models.OPENAI_TRANSCRIBE_DEFAULT, ai_models.ANTHROPIC_STRONG_DEFAULT)
