"""Endereços aceitos, porta e pasta de dados do agente, iguais no Windows e no Mac."""
from __future__ import annotations

import os
import sys
from pathlib import Path

# A página tenta estas portas em ordem; o agente usa a primeira livre.
PORTS = (47920, 47921, 47922)

ALLOWED_ORIGINS = frozenset({  # todo endereço em que o SiSFarm/SiSGeo abre (faltar um = "Este site não pode usar o scanner")
    "https://app.sisfarm.com.br",
    "https://sisfarm.com.br",
    "https://www.sisfarm.com.br",
    "https://fazenda-bela-vista-web.onrender.com",
})
DEV_ORIGINS = frozenset({"http://localhost:8000", "http://127.0.0.1:8000"})

# Fabricantes de scanner (códigos USB). Igual ao catálogo do servidor (app/data/scanners.json); há teste que compara.
# Só estes vão na lista de USB: mouse, celular e pen drive da pessoa nunca saem da máquina.
SCANNER_USB_VENDORS = frozenset({
    "29cc", "040a",  # Kodak Alaris, Kodak
    "03f0",  # HP
    "04b8",  # Epson
    "04a9",  # Canon
    "04f9",  # Brother
    "04c5",  # Fujitsu / PFU (Ricoh)
    "0638",  # Avision
    "07b3",  # Plustek
    "04da",  # Panasonic
    "0924",  # Xerox
    "04e8",  # Samsung
    "043d",  # Lexmark
    "0482",  # Kyocera
    "232b",  # Pantum
    "04a7",  # Visioneer
})


def system() -> str:
    if sys.platform.startswith("win"):
        return "windows"
    if sys.platform == "darwin":
        return "mac"
    return "linux"


def allowed_origins() -> frozenset[str]:
    """Em desenvolvimento (SISFARM_SCANNER_DEV=1) aceita também o site rodando na própria máquina."""
    return ALLOWED_ORIGINS | DEV_ORIGINS if os.environ.get("SISFARM_SCANNER_DEV") == "1" else ALLOWED_ORIGINS


def data_dir() -> Path:
    if system() == "windows":
        base = Path(os.environ.get("APPDATA") or Path.home() / "AppData" / "Roaming")
        path = base / "SiSFarm Scanner"
    elif system() == "mac":
        path = Path.home() / "Library" / "Application Support" / "SiSFarm Scanner"
    else:
        path = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "sisfarm-scanner"
    path.mkdir(parents=True, exist_ok=True)
    return path

# Quem assina o instalador do driver de cada marca (igual ao app/data/scanners.json; há teste que compara).
DRIVER_SIGNERS = {
    "kodak": ('Kodak Alaris', 'Eastman Kodak'),
    "hp": ('HP Inc', 'Hewlett-Packard', 'HP Development Company'),
    "epson": ('Seiko Epson', 'Epson America'),
    "canon": ('Canon',),
    "brother": ('Brother Industries',),
    "fujitsu": ('PFU Limited', 'PFU', 'Fujitsu', 'Ricoh'),
    "avision": ('Avision',),
    "plustek": ('Plustek',),
    "panasonic": ('Panasonic',),
    "xerox": ('Xerox',),
    "samsung": ('HP Inc', 'Hewlett-Packard', 'Samsung Electronics'),
    "lexmark": ('Lexmark',),
    "kyocera": ('Kyocera',),
    "pantum": ('Pantum',),
    "visioneer": ('Visioneer', 'Xerox'),
}
