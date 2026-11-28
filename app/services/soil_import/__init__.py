"""Serviço híbrido de leitura automática de laudos laboratoriais de análise de solo."""

from app.services.soil_import.normalizer import (
    detect_merge_suggestions,
    merge_chemical_and_physical,
    normalize_method,
    normalize_sample,
    normalize_unit,
)
from app.services.soil_import.pdf_extractor import extract_pdf_locally, prepare_image_for_vision
from app.services.soil_import.pii import redact_pii
from app.services.soil_import.schema import ExtractedMeasurement, ExtractedReport, ExtractedSample
from app.services.soil_import.service import UploadedReportFile, process_soil_report_batch

__all__ = [
    "ExtractedMeasurement",
    "ExtractedReport",
    "ExtractedSample",
    "UploadedReportFile",
    "detect_merge_suggestions",
    "extract_pdf_locally",
    "merge_chemical_and_physical",
    "normalize_method",
    "normalize_sample",
    "normalize_unit",
    "prepare_image_for_vision",
    "process_soil_report_batch",
    "redact_pii",
]
