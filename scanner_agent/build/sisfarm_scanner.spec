# -*- mode: python -*-
# Receita do PyInstaller para o SiSFarm Scanner, igual no Windows e no Mac. Rodar na raiz do projeto:
#   python -m PyInstaller --noconfirm scanner_agent/build/sisfarm_scanner.spec --distpath dist-scanner/dist --workpath dist-scanner/build
import subprocess
import sys
from pathlib import Path

ROOT = Path(SPECPATH).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scanner_agent import VERSION  # noqa: E402

MAC = sys.platform == "darwin"
ASSETS = ROOT / "scanner_agent" / "assets"
NAME = "SiSFarm Scanner"


def make_icon() -> str:
    from PIL import Image

    out = ROOT / "dist-scanner" / "icones"
    out.mkdir(parents=True, exist_ok=True)
    if MAC:
        iconset = out / "icone.iconset"
        iconset.mkdir(exist_ok=True)
        src = Image.open(ASSETS / "icone-mac.png")
        for size in (16, 32, 128, 256, 512):
            src.resize((size, size), Image.LANCZOS).save(iconset / f"icon_{size}x{size}.png")
            src.resize((size * 2, size * 2), Image.LANCZOS).save(iconset / f"icon_{size}x{size}@2x.png")
        subprocess.run(["iconutil", "-c", "icns", str(iconset), "-o", str(out / "icone.icns")], check=True)
        return str(out / "icone.icns")
    ico = out / "icone.ico"
    Image.open(ASSETS / "icone.png").save(ico, sizes=[(s, s) for s in (16, 24, 32, 48, 64, 128, 256)])
    return str(ico)


ICON = make_icon()
if MAC:
    hidden = ["pystray._darwin", "ImageCaptureCore", "AppKit", "Foundation", "objc", "PyObjCTools.AppHelper"]
    excludes = ["tkinter"]
else:
    hidden = ["pystray._win32", "comtypes", "comtypes.client", "twain", "tkinter"]
    excludes = []

a = Analysis(
    [str(ROOT / "scanner_agent" / "build" / "entrada.py")],
    pathex=[str(ROOT)],
    datas=[(str(ASSETS / "bandeja.png"), "scanner_agent/assets")],
    hiddenimports=hidden,
    excludes=excludes + ["app", "fastapi", "sqlalchemy", "pytest"],
)
pyz = PYZ(a.pure)
exe = EXE(pyz, a.scripts, [], exclude_binaries=True, name=NAME, console=False, icon=ICON, upx=False)
coll = COLLECT(exe, a.binaries, a.datas, name=NAME, upx=False)

if MAC:
    app = BUNDLE(
        coll,
        name=f"{NAME}.app",
        icon=ICON,
        bundle_identifier="br.com.sisfarm.scanner",
        version=VERSION,
        info_plist={
            "CFBundleDisplayName": NAME,
            "CFBundleShortVersionString": VERSION,
            "CFBundleVersion": VERSION,
            "LSUIElement": True,  # só o ícone na barra de cima, sem Dock
            "LSMinimumSystemVersion": "11.0",
            "NSHumanReadableCopyright": "SiSFarm",
            # macOS 15+: pede licença para procurar o scanner na rede local
            "NSLocalNetworkUsageDescription": "O SiSFarm Scanner procura o scanner na sua rede (Wi-Fi) para digitalizar documentos.",
            "NSBonjourServices": ["_uscan._tcp", "_uscans._tcp"],
        },
    )
