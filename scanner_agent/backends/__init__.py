"""Cada caminho até o scanner: `discover()` devolve aparelhos no formato de /api/scanner/identificar e `scan()` devolve
as páginas em JPEG. Os de um sistema só importam as bibliotecas dele na hora de usar."""
from __future__ import annotations

from dataclasses import dataclass

COLORS = ("cinza", "cor", "pb")


class ScanFailed(RuntimeError):
    """Erro com texto para a pessoa (vai direto para a tela)."""


@dataclass(frozen=True)
class ScanOptions:
    dpi: int = 300
    color: str = "cinza"  # cinza | cor | pb
    feeder: bool | None = None  # None = alimentador se tiver papel nele; senão o vidro
    duplex: bool = False
    max_pages: int = 80

    @classmethod
    def from_json(cls, data: dict) -> "ScanOptions":
        dpi = int(data.get("dpi") or 300)
        color = str(data.get("color") or "cinza")
        feeder = data.get("feeder")
        return cls(
            dpi=min(max(dpi, 100), 600),
            color=color if color in COLORS else "cinza",
            feeder=None if feeder is None else bool(feeder),
            duplex=bool(data.get("duplex")),
        )


def device(source: str, name: str, *, manufacturer: str = "", model: str = "", address: str = "",
           usb_vendor_id: str = "", usb_product_id: str = "") -> dict[str, str]:
    return {"source": source, "name": name, "manufacturer": manufacturer, "model": model, "address": address,
            "usb_vendor_id": usb_vendor_id, "usb_product_id": usb_product_id}
