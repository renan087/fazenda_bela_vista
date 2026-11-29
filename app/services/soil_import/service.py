"""Orquestrador da importação inteligente de laudos de solo.

Controla:
- Validação de arquivos (tipo, tamanho, quantidade por lote)
- Controle de consumo / cota (horária e diária por fazenda)
- Prevenção de processamentos duplicados (cache por SHA-256)
- Pipeline híbrido (extração local de PDF + PII redaction -> IA econômica -> fallback multimodal/avançado)
- Normalização determinística e validações agronômicas no backend
- Detecção de associação entre laudos químicos e físicos/granulométricos
- Detecção de laudos potencialmente duplicados já salvos no banco
- Emissão de eventos reais de progresso para animação na interface
"""
from __future__ import annotations

import hashlib
import logging
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.models.soil_analysis import SoilAnalysis
from app.models.soil_report_import import SoilReportImport
from app.services.soil_import.ai_client import interpret_soil_document
from app.services.soil_import.normalizer import detect_merge_suggestions, normalize_sample
from app.services.soil_import.pdf_extractor import extract_pdf_locally, prepare_image_for_vision
from app.services.soil_import.pii import redact_pii
from app.services.soil_import.schema import ExtractedReport
from app.services.soil_measurements import parse_metadata

logger = logging.getLogger(__name__)

ALLOWED_CONTENT_TYPES = {
    "application/pdf": "pdf",
    "image/jpeg": "image",
    "image/jpg": "image",
    "image/png": "image",
    "image/webp": "image",
}
ALLOWED_EXTENSIONS = {
    ".pdf": ("application/pdf", "pdf"),
    ".jpg": ("image/jpeg", "image"),
    ".jpeg": ("image/jpeg", "image"),
    ".png": ("image/png", "image"),
    ".webp": ("image/webp", "image"),
}


@dataclass
class UploadedReportFile:
    filename: str
    content_type: str
    data: bytes


def _classify_file(filename: str, content_type: str, data: bytes) -> tuple[str, str]:
    """Retorna ``(content_type_normalizado, kind)`` onde kind é 'pdf' ou 'image'."""
    name_low = (filename or "").lower().strip()
    ct_low = (content_type or "").split(";")[0].strip().lower()

    # Confirma assinatura mágica quando disponível
    head = data[:16]
    if head.lstrip().startswith(b"%PDF"):
        return "application/pdf", "pdf"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png", "image"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg", "image"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp", "image"

    if ct_low in ALLOWED_CONTENT_TYPES:
        return ("image/jpeg" if ct_low == "image/jpg" else ct_low), ALLOWED_CONTENT_TYPES[ct_low]
    for ext, pair in ALLOWED_EXTENSIONS.items():
        if name_low.endswith(ext):
            return pair
    raise ValueError(
        f"Formato não suportado em “{filename or 'arquivo'}”. Envie laudos em PDF, JPG, PNG ou WEBP."
    )


def check_import_quota(db: Session, farm_id: int, settings: Settings | None = None) -> None:
    """Impede abuso ou consumo excessivo de IA por fazenda (conta apenas chamadas reais à IA)."""
    cfg = settings or get_settings()
    now = datetime.now(timezone.utc)
    hour_ago = now - timedelta(hours=1)
    day_ago = now - timedelta(hours=24)

    base = db.query(SoilReportImport).filter(
        SoilReportImport.farm_id == farm_id,
        SoilReportImport.extraction_mode != "cached",
        SoilReportImport.status.in_(("completed", "applied")),
    )
    hourly = base.filter(SoilReportImport.created_at >= hour_ago).count()
    if hourly >= cfg.soil_import_max_per_hour:
        raise ValueError(
            f"Limite de {cfg.soil_import_max_per_hour} leituras automáticas por hora atingido nesta fazenda. "
            "Aguarde alguns minutos ou preencha o laudo manualmente."
        )
    daily = base.filter(SoilReportImport.created_at >= day_ago).count()
    if daily >= cfg.soil_import_max_per_day:
        raise ValueError(
            f"Limite diário de {cfg.soil_import_max_per_day} leituras automáticas atingido nesta fazenda. "
            "Você ainda pode cadastrar laudos manualmente."
        )


def _find_cached_import(
    db: Session,
    *,
    farm_id: int,
    file_hash: str,
    settings: Settings,
) -> SoilReportImport | None:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=max(1, settings.soil_import_cache_hours))
    return (
        db.query(SoilReportImport)
        .filter(
            SoilReportImport.farm_id == farm_id,
            SoilReportImport.file_hash == file_hash,
            SoilReportImport.status.in_(("completed", "applied")),
            SoilReportImport.parsed_payload_json.isnot(None),
            SoilReportImport.created_at >= cutoff,
        )
        .order_by(SoilReportImport.created_at.desc())
        .first()
    )


def find_duplicate_existing_analyses(
    db: Session,
    *,
    farm_id: int,
    samples: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Identifica se já existe laudo salvo no mesmo talhão/data/profundidade para evitar sobrescrita acidental."""
    existing = (
        db.query(SoilAnalysis)
        .filter(SoilAnalysis.farm_id == farm_id)
        .order_by(SoilAnalysis.analysis_date.desc())
        .all()
    )
    if not existing:
        return {}

    by_key: dict[tuple[int, str, bool], SoilAnalysis] = {}
    for row in existing:
        md = parse_metadata(row.laboratory_metadata)
        is_sub = md.get("depth_from_cm") is not None and float(md["depth_from_cm"]) >= 15
        by_key.setdefault((row.plot_id, row.analysis_date.isoformat(), is_sub), row)
        if md.get("collected"):
            by_key.setdefault((row.plot_id, str(md["collected"]), is_sub), row)

    matches: dict[str, dict[str, Any]] = {}
    for sample in samples:
        pid = sample.get("suggested_plot_id")
        eff_date = sample.get("effective_date")
        if not pid or not eff_date:
            continue
        is_sub = sample.get("depth_from_cm") is not None and float(sample["depth_from_cm"]) >= 15
        found = by_key.get((int(pid), str(eff_date), is_sub))
        if found:
            matches[sample["uid"]] = {
                "analysis_id": found.id,
                "date": found.analysis_date.strftime("%d/%m/%Y"),
                "laboratory": found.laboratory or "",
            }
    return matches


def process_soil_report_batch(
    session_factory: Callable[[], Session],
    *,
    farm_id: int,
    organization_id: int | None,
    user_id: int | None,
    files: list[UploadedReportFile],
    plots: list[dict[str, Any]],
    force_reprocess: bool = False,
    settings: Settings | None = None,
) -> Iterator[dict[str, Any]]:
    """Processa 1 ou mais laudos (PDF/imagem) emitindo eventos reais de progresso a cada etapa.

    O último evento emitido tem ``type == "result"`` (sucesso) ou ``type == "error"``.
    Cada etapa fecha sua transação antes de processar arquivos, chamar a IA ou emitir eventos.
    """
    cfg = settings or get_settings()
    batch_id = uuid.uuid4().hex[:16]

    if not files:
        yield {"type": "error", "error": "Selecione pelo menos um arquivo de laudo (PDF ou foto)."}
        return
    if len(files) > cfg.soil_import_max_files_per_batch:
        yield {
            "type": "error",
            "error": f"Envie no máximo {cfg.soil_import_max_files_per_batch} arquivos por vez.",
        }
        return

    max_bytes = cfg.soil_import_max_file_mb * 1024 * 1024
    yield {
        "type": "stage",
        "step": 1,
        "total_steps": 5,
        "code": "validating",
        "label": "Recebendo e validando os arquivos…",
        "detail": f"{len(files)} arquivo{'s' if len(files) > 1 else ''} recebido{'s' if len(files) > 1 else ''}.",
    }

    validated: list[tuple[UploadedReportFile, str, str, str]] = []
    seen_hashes: set[str] = set()
    for f in files:
        if not f.data:
            yield {"type": "error", "error": f"O arquivo “{f.filename or 'sem nome'}” está vazio."}
            return
        if len(f.data) > max_bytes:
            yield {
                "type": "error",
                "error": f"O arquivo “{f.filename}” excede o limite de {cfg.soil_import_max_file_mb} MB.",
            }
            return
        try:
            norm_ct, kind = _classify_file(f.filename, f.content_type, f.data)
        except ValueError as exc:
            yield {"type": "error", "error": str(exc)}
            return
        digest = hashlib.sha256(f.data).hexdigest()
        if digest in seen_hashes:
            # Mesmo arquivo enviado duas vezes no mesmo arraste: ignora duplicata silenciosamente com aviso
            continue
        seen_hashes.add(digest)
        validated.append((f, norm_ct, kind, digest))

    all_samples: list[dict[str, Any]] = []
    documents_summary: list[dict[str, Any]] = []
    global_warnings: list[str] = []
    now = datetime.now(timezone.utc)
    expires = now + timedelta(hours=max(24, cfg.soil_import_cache_hours))

    for idx, (ufile, norm_ct, kind, digest) in enumerate(validated, start=1):
        prefix = f"[{idx}/{len(validated)}] " if len(validated) > 1 else ""

        cached_report = None
        try:
            with session_factory() as db, db.begin():
                cached = None if force_reprocess else _find_cached_import(db, farm_id=farm_id, file_hash=digest, settings=cfg)
                if cached is not None:
                    try:
                        cached_report = ExtractedReport.model_validate_json(cached.parsed_payload_json or "{}")
                    except ValueError:
                        pass
                if cached_report is None:
                    check_import_quota(db, farm_id, cfg)
                else:
                    cached_id = cached.id
                    cached_model = cached.ai_model or ""
                    if not cached.file_data:
                        cached.file_data = ufile.data
        except ValueError as exc:
            yield {"type": "error", "error": str(exc)}
            return

        if cached_report is not None:
            yield {
                "type": "stage",
                "step": 2,
                "total_steps": 5,
                "code": "extracting",
                "label": f"{prefix}Documento já lido recentemente — reutilizando leitura…",
                "detail": f"{ufile.filename} (sem custo adicional de IA).",
            }
            documents_summary.append({
                "import_id": cached_id,
                "filename": ufile.filename,
                "content_type": norm_ct,
                "kind": kind,
                "document_type": cached_report.document_type,
                "laboratory": cached_report.laboratory_name or "",
                "extraction_mode": "cached",
                "ai_model": cached_model,
                "escalated": False,
                "sample_count": len(cached_report.samples),
                "preview_url": f"/analise-solo/importacoes/{cached_id}/arquivo",
                "warnings": list(cached_report.warnings or []),
            })
            for s_idx, sample in enumerate(cached_report.samples, start=1):
                all_samples.append(
                    normalize_sample(
                        sample,
                        report=cached_report,
                        source_import_id=cached_id,
                        source_filename=ufile.filename,
                        sample_index=s_idx,
                        plots=plots,
                    )
                )
            continue

        # Etapa 2: Extração local de PDF ou preparo da imagem
        mode = "multimodal_vision"
        redacted_text: str | None = None
        prepared_img = None
        pdf_info = None
        pii_masked = 0

        if kind == "pdf":
            yield {
                "type": "stage",
                "step": 2,
                "total_steps": 5,
                "code": "extracting",
                "label": f"{prefix}Extraindo texto e tabelas do PDF…",
                "detail": ufile.filename,
            }
            try:
                pdf_info = extract_pdf_locally(ufile.data)
            except ValueError as exc:
                yield {"type": "error", "error": str(exc)}
                return
            if pdf_info.text_sufficient:
                redacted_text, pii_masked = redact_pii(pdf_info.full_text)
                mode = "local_text"
            else:
                mode = "multimodal_vision"
        else:
            yield {
                "type": "stage",
                "step": 2,
                "total_steps": 5,
                "code": "extracting",
                "label": f"{prefix}Preparando imagem para leitura visual…",
                "detail": ufile.filename,
            }
            try:
                prepared_img = prepare_image_for_vision(ufile.data, norm_ct)
            except ValueError as exc:
                yield {"type": "error", "error": str(exc)}
                return
            global_warnings.extend(prepared_img.warnings)

        # Cria registro de controle da importação
        record = SoilReportImport(
            farm_id=farm_id,
            organization_id=organization_id,
            user_id=user_id,
            batch_id=batch_id,
            file_hash=digest,
            filename=(ufile.filename or "laudo")[:255],
            content_type=norm_ct,
            file_size=len(ufile.data),
            file_data=ufile.data,
            status="pending",
            extraction_mode=mode,
            created_at=now,
            expires_at=expires,
        )
        with session_factory() as db, db.begin():
            db.add(record)
            db.flush()
            import_id = record.id

        # Etapa 3: Interpretação com IA
        mode_detail = (
            "Leitura econômica a partir do texto extraído localmente"
            + (f" ({pii_masked} dado(s) pessoal(is) protegido(s))" if pii_masked else "")
            if mode == "local_text"
            else "Leitura visual multimodal do documento"
        )
        yield {
            "type": "stage",
            "step": 3,
            "total_steps": 5,
            "code": "interpreting",
            "label": f"{prefix}Identificando amostras, parâmetros e unidades…",
            "detail": mode_detail,
        }

        try:
            ai_res = interpret_soil_document(
                filename=ufile.filename,
                mode=mode,
                text_content=redacted_text,
                image_media_type=prepared_img.media_type if prepared_img else None,
                image_b64=prepared_img.base64_data if prepared_img else None,
                pdf_bytes=ufile.data if kind == "pdf" else None,
                expect_samples=True,
                settings=cfg,
            )
        except Exception as exc:
            if isinstance(exc, ValueError):
                error = detail = str(exc)
            else:
                logger.exception("Erro inesperado ao interpretar laudo de solo %s", import_id)
                error = "Não foi possível ler este laudo agora. Tente novamente ou preencha os números manualmente."
                detail = f"{type(exc).__name__}: {exc}"
            with session_factory() as db, db.begin():
                record = db.get(SoilReportImport, import_id)
                record.status = "failed"
                record.error_message = detail[:1000]
            yield {"type": "error", "error": error}
            return

        with session_factory() as db, db.begin():
            record = db.get(SoilReportImport, import_id)
            record.status = "completed"
            record.extraction_mode = ai_res.extraction_mode
            record.ai_provider = ai_res.provider
            record.ai_model = ai_res.model
            record.escalated = ai_res.escalated
            record.prompt_tokens = ai_res.prompt_tokens
            record.completion_tokens = ai_res.completion_tokens
            record.estimated_cost_usd = ai_res.estimated_cost_usd
            record.parsed_payload_json = ai_res.report.model_dump_json()

        doc_warnings = list(ai_res.report.warnings or [])
        if ai_res.report.document_type == "not_soil_report":
            doc_warnings.append(
                f"O arquivo “{ufile.filename}” não parece ser um laudo de análise de solo."
            )
            global_warnings.append(doc_warnings[-1])

        documents_summary.append({
            "import_id": import_id,
            "filename": ufile.filename,
            "content_type": norm_ct,
            "kind": kind,
            "document_type": ai_res.report.document_type,
            "laboratory": ai_res.report.laboratory_name or "",
            "extraction_mode": ai_res.extraction_mode,
            "ai_model": ai_res.model,
            "escalated": ai_res.escalated,
            "sample_count": len(ai_res.report.samples),
            "preview_url": f"/analise-solo/importacoes/{import_id}/arquivo",
            "warnings": doc_warnings,
        })

        # Etapa 4: Normalização e validação agronômica determinística
        yield {
            "type": "stage",
            "step": 4,
            "total_steps": 5,
            "code": "validating_agronomy",
            "label": f"{prefix}Convertendo unidades e conferindo consistência agronômica…",
            "detail": f"{len(ai_res.report.samples)} amostra(s) encontrada(s) em {ufile.filename}.",
        }

        for s_idx, sample in enumerate(ai_res.report.samples, start=1):
            all_samples.append(
                normalize_sample(
                    sample,
                    report=ai_res.report,
                    source_import_id=import_id,
                    source_filename=ufile.filename,
                    sample_index=s_idx,
                    plots=plots,
                )
            )

    # Etapa 5: Associação entre laudos químicos e físicos + verificação de duplicidade
    yield {
        "type": "stage",
        "step": 5,
        "total_steps": 5,
        "code": "matching",
        "label": "Verificando associação entre laudos químicos e físicos…",
        "detail": f"{len(all_samples)} amostra(s) prontas para conferência.",
    }

    merge_suggestions = detect_merge_suggestions(all_samples)
    with session_factory() as db:
        existing_duplicates = find_duplicate_existing_analyses(db, farm_id=farm_id, samples=all_samples)
    for sample in all_samples:
        dup = existing_duplicates.get(sample["uid"])
        if dup:
            sample["existing_duplicate"] = dup

    yield {
        "type": "result",
        "ok": True,
        "batch_id": batch_id,
        "documents": documents_summary,
        "samples": all_samples,
        "merge_suggestions": merge_suggestions,
        "warnings": list(dict.fromkeys(global_warnings)),
    }
