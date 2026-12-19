"""WIA no Windows (biblioteca comtypes): o driver que o próprio Windows usa nas multifuncionais HP, Epson, Canon e Brother.
Ainda não conferido num aparelho real (passo 4)."""
from __future__ import annotations

from scanner_agent.backends import ScanFailed, ScanOptions, device

SCANNER_TYPE = 1
FORMAT_JPEG = "{B96B3CAE-0728-11D3-9D7B-0000F81EF32E}"
# propriedades WIA (número → significado)
DOC_HANDLING_SELECT, DOC_HANDLING_STATUS, PAGES = 3088, 3087, 3096
FEEDER, FLATBED, DUPLEX, FEED_READY = 0x001, 0x002, 0x004, 0x001
INTENT, X_RES, Y_RES = 6146, 6147, 6148
_INTENT = {"cor": 1, "cinza": 2, "pb": 4}  # WIA_INTENT_IMAGE_TYPE_COLOR / GRAYSCALE / TEXT
PAPER_EMPTY = (0x80210003, -2145320957)  # WIA_ERROR_PAPER_EMPTY


def _manager():
    import comtypes
    import comtypes.client

    comtypes.CoInitialize()
    return comtypes.client.CreateObject("WIA.DeviceManager", dynamic=True)  # sem gerar código: funciona no programa empacotado


def _prop(props, key):
    for i in range(1, props.Count + 1):
        p = props.Item(i)
        if p.PropertyID == key or p.Name == key:
            return p
    return None


def _set(props, key, value) -> bool:
    p = _prop(props, key)
    if p is None:
        return False
    try:
        p.Value = value
        return True
    except Exception:
        return False


def _value(props, key, default=None):
    p = _prop(props, key)
    try:
        return p.Value if p is not None else default
    except Exception:
        return default


def discover() -> list[dict[str, str]]:
    try:
        dm = _manager()
        infos = dm.DeviceInfos
        out = []
        for i in range(1, infos.Count + 1):
            info = infos.Item(i)
            if info.Type != SCANNER_TYPE:
                continue
            props = info.Properties
            out.append(device("wia", str(_value(props, "Name", "") or ""), manufacturer=str(_value(props, "Manufacturer", "") or ""),
                              address=str(info.DeviceID)))
        return out
    except Exception:
        return []


def _paper_empty(exc: Exception) -> bool:
    code = getattr(exc, "hresult", None) or (exc.args[0] if exc.args else None)
    return code in PAPER_EMPTY


def scan(address: str, opts: ScanOptions) -> list[bytes]:
    from scanner_agent.images import to_jpeg

    try:
        dm = _manager()
        info = next((dm.DeviceInfos.Item(i) for i in range(1, dm.DeviceInfos.Count + 1)
                     if str(dm.DeviceInfos.Item(i).DeviceID) == address), None)
        if info is None:
            raise ScanFailed("O scanner sumiu da lista do Windows. Confira o cabo ou o Wi-Fi e procure de novo.")
        dev = info.Connect()
    except ScanFailed:
        raise
    except ImportError as exc:
        raise ScanFailed("Falta o componente WIA no SiSFarm Scanner. Reinstale o programa.") from exc
    except Exception as exc:
        raise ScanFailed("Não consegui abrir o scanner pelo Windows. Confira se ele está ligado e livre.") from exc

    has_feeder = bool((_value(dev.Properties, 3086, 0) or 0) & FEEDER)  # WIA_DPS_DOCUMENT_HANDLING_CAPABILITIES
    loaded = bool((_value(dev.Properties, DOC_HANDLING_STATUS, 0) or 0) & FEED_READY)
    use_feeder = has_feeder and (opts.feeder or (opts.feeder is None and loaded))
    if opts.feeder and not has_feeder:
        raise ScanFailed("Este scanner não tem alimentador de folhas. Coloque o documento no vidro.")
    _set(dev.Properties, DOC_HANDLING_SELECT, (FEEDER | (DUPLEX if opts.duplex else 0)) if use_feeder else FLATBED)
    if use_feeder:
        _set(dev.Properties, PAGES, 0)  # 0 = todas as folhas
    item = dev.Items.Item(1)
    _set(item.Properties, INTENT, _INTENT[opts.color])
    _set(item.Properties, X_RES, opts.dpi)
    _set(item.Properties, Y_RES, opts.dpi)

    pages: list[bytes] = []
    while len(pages) < opts.max_pages:
        try:
            image = item.Transfer(FORMAT_JPEG)
        except Exception as exc:
            if pages and (use_feeder or _paper_empty(exc)):
                break  # acabou o papel
            if _paper_empty(exc):
                raise ScanFailed("Não há papel no alimentador. Coloque o documento e tente de novo.") from exc
            raise ScanFailed("O scanner não conseguiu digitalizar. Confira o papel e tente de novo.") from exc
        pages.append(to_jpeg(bytes(image.FileData.BinaryData), opts.dpi))
        if not use_feeder:
            break
    return pages
