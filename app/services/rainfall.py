"""Regras do registro de chuva, compartilhadas pelo web e pelo app mobile."""

from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation

MM_MIN = Decimal("0.01")
MM_MAX = Decimal("500")
SOURCE_MAX = 120
NOTES_MAX = 2000

MSG_MM = "Informe quanto choveu, em milímetros (entre 0,01 e 500 mm)."
MSG_DATE = "Informe a data da chuva."
MSG_PLOT = "Escolha ao menos um talhão desta fazenda."


class RainfallValidationError(ValueError):
    def __init__(self, field: str, message: str):
        super().__init__(message)
        self.field = field
        self.message = message


def parse_millimeters(value) -> Decimal | None:
    """Aceita número ou texto (com vírgula ou ponto). Devolve None se não for um número."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip().replace(" ", "")
    if not text:
        return None
    if "," in text:
        text = text.replace(".", "").replace(",", ".")
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    if not number.is_finite():
        return None
    return number.quantize(Decimal("0.01"))


def validate_millimeters(value) -> Decimal:
    mm = parse_millimeters(value)
    if mm is None or mm < MM_MIN or mm > MM_MAX:
        raise RainfallValidationError("millimeters", MSG_MM)
    return mm


def validate_date(value) -> date:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value or "").strip())
    except ValueError:
        raise RainfallValidationError("rainfall_date", MSG_DATE) from None


def clean_text(value, limit: int) -> str | None:
    text = str(value).strip() if value is not None else ""
    return text[:limit] or None
