"""ICA no Mac (ImageCaptureCore, o mesmo do app Captura de Imagem): scanner por USB, pela rede (Bonjour) ou compartilhado.
Usa o driver do fabricante (ex.: Kodak i940M) ou o AirScan do próprio macOS.

O ImageCaptureCore entrega os avisos na linha principal: no Mac, `__main__` deixa a linha principal girando o
`MainLoop` e o servidor HTTP roda ao lado. Quem pede (discover/scan) entrega o trabalho à linha principal e espera.
"""
from __future__ import annotations

import os
import queue
import shutil
import tempfile
import threading
import time
from collections.abc import Callable
from typing import Any

from scanner_agent.backends import ScanFailed, ScanOptions, device

A4_INCHES = (8.27, 11.69)
SCAN_TIMEOUT = 15 * 60


class MainLoop:
    """Gira o run loop do Cocoa na linha principal e executa nela o que as outras linhas pedirem."""

    current: "MainLoop | None" = None

    def __init__(self):
        self.tasks: queue.Queue[tuple[Callable[[], Any], dict]] = queue.Queue()
        self.browser = None
        self.delegate = None
        self.started: float | None = None
        self._after: Callable[[Callable[[], Any]], Any] | None = None
        MainLoop.current = self

    def attach(self) -> None:
        """Quando o ícone do menu (NSApplication) já gira a linha principal: os pedidos entram por callAfter."""
        from PyObjCTools import AppHelper

        self._after = AppHelper.callAfter
        AppHelper.callAfter(self._start_browser)

    def call(self, fn: Callable[[], Any], timeout: float = 30) -> Any:
        box: dict[str, Any] = {"done": threading.Event()}
        if self._after is not None:
            def run():
                try:
                    box["value"] = fn()
                except BaseException as exc:
                    box["error"] = exc
                box["done"].set()

            self._after(run)
            if not box["done"].wait(timeout):
                raise ScanFailed("O Mac demorou para responder ao scanner. Tente de novo.")
            if "error" in box:
                raise box["error"]
            return box.get("value")
        self.tasks.put((fn, box))
        if not box["done"].wait(timeout):
            raise ScanFailed("O Mac demorou para responder ao scanner. Tente de novo.")
        if "error" in box:
            raise box["error"]
        return box.get("value")

    def run_forever(self, stop: threading.Event | None = None) -> None:
        from Foundation import NSDate, NSRunLoop

        self._start_browser()
        loop = NSRunLoop.currentRunLoop()
        while not (stop and stop.is_set()):
            loop.runUntilDate_(NSDate.dateWithTimeIntervalSinceNow_(0.1))
            while not self.tasks.empty():
                fn, box = self.tasks.get_nowait()
                try:
                    box["value"] = fn()
                except BaseException as exc:  # devolve o erro a quem pediu
                    box["error"] = exc
                box["done"].set()

    def _start_browser(self) -> None:
        import ImageCaptureCore as ic

        self.delegate = _BrowserDelegate.alloc().init()
        self.browser = ic.ICDeviceBrowser.alloc().init()
        self.browser.setDelegate_(self.delegate)
        mask = (ic.ICDeviceTypeMaskScanner | ic.ICDeviceLocationTypeMaskLocal | ic.ICDeviceLocationTypeMaskShared
                | ic.ICDeviceLocationTypeMaskBonjour | ic.ICDeviceLocationTypeMaskRemote)
        self.browser.setBrowsedDeviceTypeMask_(mask)
        self.browser.start()
        self.started = time.monotonic()


try:
    import objc
    from Foundation import NSObject
except ImportError:  # fora do Mac
    objc = None
    NSObject = object


if objc is not None:
    class _BrowserDelegate(NSObject):
        def init(self):
            self = objc.super(_BrowserDelegate, self).init()
            if self is not None:
                self.devices = []
            return self

        def deviceBrowser_didAddDevice_moreComing_(self, browser, dev, more):
            import ImageCaptureCore as ic

            if dev.isKindOfClass_(ic.ICScannerDevice) and dev not in self.devices:  # câmera e celular ficam de fora
                self.devices.append(dev)

        def deviceBrowser_didRemoveDevice_moreGoing_(self, browser, dev, more):
            if dev in self.devices:
                self.devices.remove(dev)

    class _ScanDelegate(NSObject):
        def initWithOptions_(self, opts):
            self = objc.super(_ScanDelegate, self).init()
            if self is None:
                return None
            self.opts = opts
            self.files = []
            self.error = None
            self.done = threading.Event()
            self.asked_unit = False
            self.folder = tempfile.mkdtemp(prefix="sisfarm-scanner-")
            return self

        # ---------- sessão
        def device_didOpenSessionWithError_(self, dev, err):
            if err:
                self._fail("Não consegui abrir o scanner. Ele pode estar em uso por outro programa.")

        def deviceDidBecomeReady_(self, dev):
            self._choose_unit(dev)

        def device_didCloseSessionWithError_(self, dev, err):
            pass

        def didRemoveDevice_(self, dev):
            self._fail("O scanner foi desligado ou desconectado.")

        def device_didEncounterError_(self, dev, err):
            if err:
                self._fail("O scanner avisou um erro. Confira o papel e tente de novo.")

        # ---------- unidade (vidro ou alimentador)
        @objc.python_method
        def _wanted_unit(self, dev):
            import ImageCaptureCore as ic

            types = [int(t) for t in (dev.availableFunctionalUnitTypes() or [])]
            feeder = ic.ICScannerFunctionalUnitTypeDocumentFeeder
            if self.opts.feeder and feeder not in types:
                self._fail("Este scanner não tem alimentador de folhas. Coloque o documento no vidro.")
                return None
            if feeder in types and self.opts.feeder is not False:
                return feeder
            return ic.ICScannerFunctionalUnitTypeFlatbed if ic.ICScannerFunctionalUnitTypeFlatbed in types else (types or [None])[0]

        @objc.python_method
        def _choose_unit(self, dev):
            if self.asked_unit:
                return
            self.asked_unit = True
            wanted = self._wanted_unit(dev)
            if wanted is None:
                return
            unit = dev.selectedFunctionalUnit()
            if unit is not None and int(unit.type()) == wanted:
                self._start(dev, unit)
            else:
                dev.requestSelectFunctionalUnit_(wanted)

        def scannerDevice_didSelectFunctionalUnit_error_(self, dev, unit, err):
            if err or unit is None:
                return self._fail("Não consegui preparar o scanner. Tente de novo.")
            if not self.asked_unit:
                return self._choose_unit(dev)
            if not self.done.is_set():
                self._start(dev, unit)

        @objc.python_method
        def _start(self, dev, unit):
            import ImageCaptureCore as ic
            from Foundation import NSURL

            opts = self.opts
            res = unit.supportedResolutions()
            dpi = opts.dpi
            if res is not None and not res.containsIndex_(dpi):
                below = res.indexLessThanOrEqualToIndex_(dpi)
                dpi = below if below != 0x7FFFFFFFFFFFFFFF and below > 0 else res.firstIndex()
            unit.setResolution_(dpi)
            if opts.color == "cor":
                unit.setPixelDataType_(ic.ICScannerPixelDataTypeRGB)
                unit.setBitDepth_(8)
            elif opts.color == "pb":
                unit.setPixelDataType_(ic.ICScannerPixelDataTypeBW)
                unit.setBitDepth_(1)
            else:
                unit.setPixelDataType_(ic.ICScannerPixelDataTypeGray)
                unit.setBitDepth_(8)
            unit.setMeasurementUnit_(ic.ICScannerMeasurementUnitInches)
            if int(unit.type()) == ic.ICScannerFunctionalUnitTypeDocumentFeeder:
                unit.setDocumentType_(ic.ICScannerDocumentTypeA4)
                if unit.supportsDuplexScanning():
                    unit.setDuplexScanningEnabled_(bool(opts.duplex))
            else:
                size = unit.physicalSize()
                w, h = min(A4_INCHES[0], size.width or A4_INCHES[0]), min(A4_INCHES[1], size.height or A4_INCHES[1])
                unit.setScanArea_(((0.0, 0.0), (w, h)))
            self.dpi = dpi
            dev.setTransferMode_(ic.ICScannerTransferModeFileBased)
            dev.setDownloadsDirectory_(NSURL.fileURLWithPath_(self.folder))
            dev.setDocumentName_("pagina")
            dev.setDocumentUTI_("public.jpeg")
            dev.requestScan()

        # ---------- páginas
        def scannerDevice_didScanToURL_(self, dev, url):
            self.files.append(str(url.path()))

        def scannerDevice_didScanToURL_data_(self, dev, url, data):
            self.files.append(str(url.path()))

        def scannerDevice_didCompleteScanWithError_(self, dev, err):
            if err and not self.files:
                self.error = "O scanner não conseguiu digitalizar. Confira se há papel e tente de novo."
            dev.requestCloseSession()
            self.done.set()

        @objc.python_method
        def _fail(self, message):
            if not self.done.is_set():
                self.error = message
                self.done.set()
else:  # pragma: no cover - fora do Mac
    _BrowserDelegate = _ScanDelegate = None


def _label(dev) -> tuple[str, str]:
    name = str(dev.name() or "Scanner")
    pid = str(dev.persistentIDString() or name)
    return name, pid


def discover() -> list[dict[str, str]]:
    loop = MainLoop.current
    if loop is None:
        return []
    for _ in range(100):  # espera o laço principal ligar a busca
        if loop.started is not None:
            break
        time.sleep(0.1)
    if loop.started is None:
        return []
    time.sleep(max(0.0, 2.5 - (time.monotonic() - loop.started)))  # o Bonjour leva um instante na 1ª vez

    def collect():
        out = []
        for dev in list(loop.delegate.devices):
            name, pid = _label(dev)
            out.append(device("ica", name, address=pid))
        return out

    return loop.call(collect)


def scan(address: str, opts: ScanOptions) -> list[bytes]:
    from scanner_agent.images import to_jpeg

    loop = MainLoop.current
    if loop is None:
        raise ScanFailed("O caminho de scanner do Mac não está ativo. Abra o SiSFarm Scanner de novo.")

    def start():
        target = next((d for d in loop.delegate.devices if _label(d)[1] == address), None)
        if target is None:
            raise ScanFailed("O scanner sumiu da lista do Mac. Confira o cabo ou o Wi-Fi e procure de novo.")
        delegate = _ScanDelegate.alloc().initWithOptions_(opts)
        target.setDelegate_(delegate)
        target.requestOpenSession()
        return delegate

    delegate = loop.call(start)
    try:
        if not delegate.done.wait(SCAN_TIMEOUT):
            raise ScanFailed("A digitalização demorou demais. Confira o scanner e tente de novo.")
        if delegate.error:
            raise ScanFailed(delegate.error)
        pages = []
        for path in sorted(delegate.files, key=os.path.getmtime)[: opts.max_pages]:
            with open(path, "rb") as fh:
                pages.append(to_jpeg(fh.read(), getattr(delegate, "dpi", opts.dpi)))
        if not pages:
            raise ScanFailed("Nenhuma folha foi lida. Coloque o documento no scanner e tente de novo.")
        return pages
    finally:
        shutil.rmtree(delegate.folder, ignore_errors=True)  # não guarda documento na máquina
