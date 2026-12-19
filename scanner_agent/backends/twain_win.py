"""TWAIN no Windows (biblioteca pytwain): o caminho dos scanners de documentos, como o Kodak ScanMate i940, Fujitsu fi,
Canon DR e Avision. Precisa do driver TWAIN do fabricante instalado (64 bits, igual ao agente).

O TWAIN exige uma janela dona e roda tudo na mesma linha de execução: cada chamada abre uma janela Tk escondida e fecha
ao terminar. Ainda não conferido num aparelho real (passo 4).
"""
from __future__ import annotations

from contextlib import contextmanager

from scanner_agent.backends import ScanFailed, ScanOptions, device

_PIXEL = {"pb": 0, "cinza": 1, "cor": 2}  # TWPT_BW, TWPT_GRAY, TWPT_RGB


@contextmanager
def _manager():
    import tkinter

    import twain

    root = tkinter.Tk()
    root.withdraw()
    try:
        with twain.SourceManager(root) as sm:
            yield twain, sm
    finally:
        root.destroy()


def discover() -> list[dict[str, str]]:
    try:
        with _manager() as (_, sm):
            names = list(sm.source_list or [])
    except Exception:  # sem pytwain ou sem gerenciador TWAIN (TWAINDSM.dll) instalado
        return []
    return [device("twain", str(name), address=str(name)) for name in names
            if "wia-" not in str(name).lower()]  # "WIA-<nome>" é o próprio WIA repetido pelo TWAIN


def _set(twain, src, cap, kind, value) -> None:
    try:
        src.set_capability(cap, kind, value)
    except Exception:
        pass  # nem todo aparelho aceita toda opção: fica o padrão dele


def scan(address: str, opts: ScanOptions) -> list[bytes]:
    from scanner_agent.images import to_jpeg

    pages: list[bytes] = []
    try:
        with _manager() as (twain, sm):
            try:
                src = sm.open_source(address)
            except Exception as exc:
                raise ScanFailed("Não consegui abrir o scanner. Confira se está ligado e se o driver TWAIN está instalado.") from exc
            if src is None:
                raise ScanFailed("O scanner não respondeu. Confira o cabo e se ele está ligado.")
            try:
                _set(twain, src, twain.ICAP_PIXELTYPE, twain.TWTY_UINT16, _PIXEL[opts.color])
                _set(twain, src, twain.ICAP_XRESOLUTION, twain.TWTY_FIX32, float(opts.dpi))
                _set(twain, src, twain.ICAP_YRESOLUTION, twain.TWTY_FIX32, float(opts.dpi))
                if opts.feeder is not False:
                    _set(twain, src, twain.CAP_FEEDERENABLED, twain.TWTY_BOOL, True)
                    _set(twain, src, twain.CAP_AUTOFEED, twain.TWTY_BOOL, True)
                _set(twain, src, twain.CAP_DUPLEXENABLED, twain.TWTY_BOOL, bool(opts.duplex))
                _set(twain, src, twain.CAP_XFERCOUNT, twain.TWTY_INT16, -1)  # todas as folhas
                src.request_acquire(show_ui=False, modal_ui=False)
                remaining = 1
                while remaining and len(pages) < opts.max_pages:
                    handle, remaining = src.xfer_image_natively()
                    try:
                        pages.append(to_jpeg(twain.dib_to_bm_file(handle), opts.dpi))
                    finally:
                        twain.global_handle_free(handle)
            finally:
                src.destroy()
    except ScanFailed:
        raise
    except ImportError as exc:
        raise ScanFailed("Falta o componente TWAIN no SiSFarm Scanner. Reinstale o programa.") from exc
    except Exception as exc:
        if pages:
            return pages  # papel acabou ou o aparelho encerrou: fica o que já veio
        raise ScanFailed("O scanner não conseguiu digitalizar. Confira se há papel e tente de novo.") from exc
    if not pages:
        raise ScanFailed("Nenhuma folha foi lida. Coloque o documento no scanner e tente de novo.")
    return pages
