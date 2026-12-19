# Janela do instalador do Mac (dmgbuild): fundo com a seta, ícone do programa à esquerda e Aplicativos à direita.
# Uso: dmgbuild -s scanner_agent/build/dmg_settings.py -D app="caminho/SiSFarm Scanner.app" -D fundo=... "SiSFarm Scanner" saida.dmg
import os.path

app = defines["app"]  # noqa: F821 (o dmgbuild passa "defines")
nome = os.path.basename(app)

format = "UDZO"
files = [app]
symlinks = {"Aplicativos": "/Applications"}
background = defines["fundo"]  # noqa: F821 (.tiff com 1x e 2x, para tela Retina)
window_rect = ((200, 160), (660, 428))  # 400 do fundo + a barra de título
default_view = "icon-view"
show_status_bar = show_tab_view = show_toolbar = show_pathbar = show_sidebar = False
icon_size = 88
text_size = 13
icon_locations = {nome: (182, 184), "Aplicativos": (441, 184)}  # centro dos cartões da arte (dmg-arte.png), um pouco acima para caber o nome
hide_extension = [nome]
