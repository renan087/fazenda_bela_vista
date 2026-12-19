"""Ícone ao lado do relógio (Windows) ou na barra de cima (Mac), com o menu do SiSFarm Scanner.

O ícone fica com a linha principal (exigência dos dois sistemas); o servidor local e a busca de versão rodam ao lado.
No Mac, a mesma linha principal atende o ImageCaptureCore (ICA).
"""
from __future__ import annotations

import logging
import threading
import webbrowser
from pathlib import Path

from scanner_agent import VERSION, autostart, config, updates

logger = logging.getLogger(__name__)
ASSETS = Path(__file__).resolve().parent / "assets"
CHECK_EVERY = 12 * 3600


class Tray:
    def __init__(self, pairing, start_server, ica_loop=None):
        self.pairing = pairing
        self.start_server = start_server
        self.ica_loop = ica_loop
        self.update: dict | None = None
        self.stop = threading.Event()
        self.icon = None

    # ---------- menu
    def _menu(self):
        import pystray

        item, Menu = pystray.MenuItem, pystray.Menu
        return Menu(
            item(f"SiSFarm Scanner {VERSION} — funcionando", None, enabled=False),
            item(lambda _: f"Baixar a versão nova ({self.update['version']})" if self.update else "", self._open_update,
                 visible=lambda _: bool(self.update)),
            Menu.SEPARATOR,
            item("Abrir junto com o computador", self._toggle_autostart, checked=lambda _: autostart.is_enabled()),
            item("Tirar a autorização dos sites", self._forget_sites),
            Menu.SEPARATOR,
            item("Sair", self._quit),
        )

    def _open_update(self, *_):
        if self.update:
            webbrowser.open(self.update["url"])

    def _toggle_autostart(self, *_):
        try:
            autostart.disable() if autostart.is_enabled() else autostart.enable()
        except Exception:
            logger.exception("Não deu para mudar o abrir com o computador")

    def _forget_sites(self, *_):
        from scanner_agent.pairing import ask_native

        if ask_native("Os sites autorizados vão precisar pedir permissão de novo para usar o scanner.\n\nContinuar?"):
            for origin in config.ALLOWED_ORIGINS | config.DEV_ORIGINS:
                self.pairing.forget(origin)

    def _quit(self, *_):
        self.stop.set()
        if self.icon is not None:
            self.icon.stop()

    # ---------- versão nova
    def _watch_updates(self):
        wait = 10  # a primeira consulta logo depois de abrir; depois, duas vezes por dia
        while not self.stop.wait(wait):
            wait = CHECK_EVERY
            found = updates.check()
            if found and found != self.update:
                self.update = found
                self.icon.update_menu()
                try:
                    self.icon.notify(f"Há uma versão nova do SiSFarm Scanner ({found['version']}). Baixe pelo menu do ícone.",
                                     "SiSFarm Scanner")
                except Exception:
                    pass

    # ---------- ligar
    def _setup(self, icon):
        icon.visible = True
        if self.ica_loop is not None:
            self.ica_loop.attach()
        self.start_server()
        threading.Thread(target=self._watch_updates, name="versao", daemon=True).start()

    def run(self) -> None:
        import pystray
        from PIL import Image

        if config.system() == "mac":
            _hide_from_dock()
        image = Image.open(ASSETS / "bandeja.png")
        self.icon = pystray.Icon("sisfarm-scanner", image, "SiSFarm Scanner", menu=self._menu())
        self.icon.run(setup=self._setup)


def _hide_from_dock() -> None:
    """Sem ícone no Dock nem no Cmd+Tab (no programa instalado o Info.plist já faz isso; aqui vale para o desenvolvimento)."""
    try:
        from AppKit import NSApplication, NSApplicationActivationPolicyAccessory

        NSApplication.sharedApplication().setActivationPolicy_(NSApplicationActivationPolicyAccessory)
    except Exception:
        pass
