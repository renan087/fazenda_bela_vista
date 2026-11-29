import re


def calculate_check_digit(base_43: str) -> str:
    """Calcula o dígito verificador da NF-e pelo Módulo 11."""
    if not isinstance(base_43, str) or not re.fullmatch(r"[0-9]{43}", base_43):
        raise ValueError("A base da chave de acesso deve conter exatamente 43 dígitos numéricos.")
    total = sum(int(digit) * (2 + index % 8) for index, digit in enumerate(reversed(base_43)))
    remainder = total % 11
    return "0" if remainder in (0, 1) else str(11 - remainder)
