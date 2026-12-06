"""Rateio do custo entre setores. A soma das partes é sempre igual ao total, ao centavo."""

from __future__ import annotations

from dataclasses import dataclass

METHODS = {
    "igual": "Igual",
    "area": "Pela área",
    "horas": "Pelas horas",
    "producao": "Pela produção",
    "manual": "Manual",
}
DEFAULT_METHOD = "igual"


@dataclass(frozen=True)
class Target:
    plot_id: int | None  # None = geral da fazenda
    area: float = 0
    hours: float = 0
    quantity: float = 0


def _cents(value: float) -> int:
    return int(round(float(value) * 100))


def split(total: float, targets: list[Target], method: str, manual: dict | None = None) -> list[tuple[int | None, float]]:
    """Divide `total` entre os setores. Arredonda em centavos e põe a sobra no último setor."""
    if not targets:
        raise ValueError("Escolha pelo menos um setor.")
    if len({t.plot_id for t in targets}) != len(targets):
        raise ValueError("O mesmo setor foi escolhido duas vezes.")
    total_c = _cents(total)
    if len(targets) == 1:
        return [(targets[0].plot_id, total_c / 100)]
    if method not in METHODS:
        raise ValueError("Escolha como dividir entre os setores.")
    if method == "manual":
        manual = manual or {}
        parts = [_cents(manual.get(t.plot_id, 0) or 0) for t in targets]
        if any(p < 0 for p in parts):
            raise ValueError("Use valores positivos em cada setor.")
        diff = total_c - sum(parts)
        if diff:
            word = "Faltam" if diff > 0 else "Sobram"
            raise ValueError(f"{word} R$ {abs(diff) / 100:,.2f} para fechar o total.".replace(",", "X").replace(".", ",").replace("X", "."))
        return [(t.plot_id, p / 100) for t, p in zip(targets, parts)]
    weights = {
        "igual": [1.0] * len(targets),
        "area": [float(t.area or 0) for t in targets],
        "horas": [float(t.hours or 0) for t in targets],
        "producao": [float(t.quantity or 0) for t in targets],
    }[method]
    if any(w < 0 for w in weights) or sum(weights) <= 0:
        missing = {"area": "a área", "horas": "as horas", "producao": "a quantidade"}[method]
        raise ValueError(f"Informe {missing} de cada setor ou escolha outro jeito de dividir.")
    wsum = sum(weights)
    parts = [int(total_c * w / wsum) for w in weights[:-1]]
    parts.append(total_c - sum(parts))
    return [(t.plot_id, p / 100) for t, p in zip(targets, parts)]
