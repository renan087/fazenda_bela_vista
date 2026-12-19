#!/bin/bash
# Monta o SiSFarm Scanner para Mac e o .dmg (arrastar para Aplicativos). Uso: scanner_agent/build/build_mac.sh Apple|Intel
set -euo pipefail
cd "$(dirname "$0")/../.."
KIND="${1:-Apple}"
OUT=dist-scanner
rm -rf "$OUT/dist" "$OUT/build" "$OUT/dmg"
python -m PyInstaller --noconfirm --clean scanner_agent/build/sisfarm_scanner.spec --distpath "$OUT/dist" --workpath "$OUT/build"
# Assinatura local gratuita ("ad hoc"): sem ela o Mac com chip Apple não abre o programa. Não é a assinatura da Apple.
# Antes, uma cópia sem os atributos extras do Finder, que o codesign recusa.
mkdir -p "$OUT/dmg"
APP="$OUT/dmg/SiSFarm Scanner.app"
ditto --norsrc --noextattr --noqtn "$OUT/dist/SiSFarm Scanner.app" "$APP"
codesign -s - --force --deep "$APP"
codesign --verify --deep --strict "$APP"
DMG="$OUT/SiSFarm-Scanner-Mac-$KIND.dmg"
rm -f "$DMG"
# Janela do instalador: fundo com a seta "arraste para Aplicativos" (1x e 2x num .tiff, para tela Retina)
tiffutil -cathidpicheck scanner_agent/assets/dmg-fundo.png scanner_agent/assets/dmg-fundo@2x.png -out "$OUT/dmg-fundo.tiff"
python -m dmgbuild -s scanner_agent/build/dmg_settings.py -D app="$APP" -D fundo="$OUT/dmg-fundo.tiff" "SiSFarm Scanner" "$DMG"
echo "Pronto: $DMG"
