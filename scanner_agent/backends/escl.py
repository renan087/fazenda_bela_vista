"""eSCL (AirScan / Mopria): scanner na rede sem driver, no Windows e no Mac. HP Smart Tank, Epson EcoTank, Canon,
Brother e quase toda multifuncional com Wi-Fi de 2015 para cá.

Procura pelo Bonjour/mDNS (_uscan._tcp e _uscans._tcp) e escaneia por HTTP: POST ScanJobs → GET NextDocument até 404.
"""
from __future__ import annotations

import ipaddress
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field

from scanner_agent.backends import ScanFailed, ScanOptions, device

SERVICES = ("_uscan._tcp.local.", "_uscans._tcp.local.")
NS = {"scan": "http://schemas.hp.com/imaging/escl/2011/05/03", "pwg": "http://www.pwg.org/schemas/2010/12/sm"}
A4 = (2480, 3508)  # em 1/300 de polegada
_COLOR = {"cinza": "Grayscale8", "cor": "RGB24", "pb": "BlackAndWhite1"}
TIMEOUT = 120


@dataclass
class Capabilities:
    make_and_model: str = ""
    manufacturer: str = ""
    platen: bool = False
    feeder: bool = False
    duplex: bool = False
    max_size: dict[str, tuple[int, int]] = field(default_factory=dict)  # platen/feeder → (largura, altura)
    resolutions: dict[str, list[int]] = field(default_factory=dict)
    colors: dict[str, list[str]] = field(default_factory=dict)


# --------------------------------------------------------------------------- rede

def _is_local(url: str) -> bool:
    host = urllib.parse.urlsplit(url).hostname or ""
    if host.endswith(".local") or host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_private or ipaddress.ip_address(host).is_link_local
    except ValueError:
        return False


def _open(req: urllib.request.Request | str, timeout: float = TIMEOUT):
    url = req.full_url if isinstance(req, urllib.request.Request) else req
    if not _is_local(url):
        raise ScanFailed("Só aceito scanner da rede local.")
    ctx = None
    if url.startswith("https://"):  # scanner usa certificado próprio, sem autoridade: aceito só na rede local
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return urllib.request.urlopen(req, timeout=timeout, context=ctx)


def discover(wait: float = 2.5) -> list[dict[str, str]]:
    try:
        from zeroconf import ServiceBrowser, Zeroconf
    except ImportError:
        return []

    found: dict[str, dict[str, str]] = {}

    class Listener:
        def add_service(self, zc, kind, name):
            info = zc.get_service_info(kind, name, timeout=2000)
            if not info:
                return
            props = {k.decode(errors="ignore"): (v or b"").decode(errors="ignore") for k, v in info.properties.items()}
            addresses = info.parsed_addresses()
            ipv4 = [a for a in addresses if ":" not in a]
            host = (ipv4 or addresses or [""])[0]
            if not host:
                return
            host = f"[{host}]" if ":" in host else host
            scheme = "https" if kind.startswith("_uscans") else "http"
            base = f"{scheme}://{host}:{info.port}/{props.get('rs', 'eSCL').strip('/')}"
            key = props.get("UUID") or name
            if key in found and scheme == "https":
                return  # o mesmo aparelho nos dois serviços: fica o http, mais aceito
            label = props.get("ty") or name.split("._")[0]
            found[key] = device("escl", label, manufacturer=props.get("mfg", ""), model=props.get("mdl", ""), address=base)

        update_service = add_service

        def remove_service(self, zc, kind, name):
            pass

    zc = Zeroconf()
    try:
        ServiceBrowser(zc, list(SERVICES), Listener())
        time.sleep(wait)
    finally:
        zc.close()
    return list(found.values())


# --------------------------------------------------------------------------- capacidades

def _ints(node, path: str) -> list[int]:
    return sorted({int(e.text) for e in node.iterfind(path, NS) if (e.text or "").strip().isdigit()})


def parse_capabilities(xml: bytes) -> Capabilities:
    root = ET.fromstring(xml)
    caps = Capabilities(
        make_and_model=root.findtext("pwg:MakeAndModel", "", NS).strip(),
        manufacturer=root.findtext("scan:Manufacturer", "", NS).strip(),
    )
    for key, path in (("platen", "scan:Platen/scan:PlatenInputCaps"), ("feeder", "scan:Adf/scan:AdfSimplexInputCaps")):
        node = root.find(path, NS)
        if node is None:
            continue
        setattr(caps, key, True)
        caps.max_size[key] = (int(node.findtext("scan:MaxWidth", "0", NS)), int(node.findtext("scan:MaxHeight", "0", NS)))
        caps.resolutions[key] = _ints(node, ".//scan:DiscreteResolution/scan:XResolution")
        caps.colors[key] = [e.text.strip() for e in node.iterfind(".//scan:ColorMode", NS) if e.text]
    caps.duplex = root.find("scan:Adf/scan:AdfDuplexInputCaps", NS) is not None
    return caps


def capabilities(base: str) -> Capabilities:
    with _open(f"{base}/ScannerCapabilities", timeout=15) as resp:
        return parse_capabilities(resp.read())


def feeder_loaded(base: str) -> bool:
    try:
        with _open(f"{base}/ScannerStatus", timeout=10) as resp:
            root = ET.fromstring(resp.read())
        return (root.findtext("scan:AdfState", "", NS) or "").strip() == "ScannerAdfLoaded"
    except Exception:
        return False


def _nearest(options: list[int], wanted: int) -> int:
    if not options:
        return wanted
    below = [r for r in options if r <= wanted]
    return max(below) if below else min(options)


def scan_settings(caps: Capabilities, opts: ScanOptions, use_feeder: bool) -> tuple[bytes, int]:
    unit = "feeder" if use_feeder else "platen"
    dpi = _nearest(caps.resolutions.get(unit, []), opts.dpi)
    width, height = A4
    max_w, max_h = caps.max_size.get(unit, A4)
    width, height = min(width, max_w or width), min(height, max_h or height)
    color = _COLOR[opts.color]
    if caps.colors.get(unit) and color not in caps.colors[unit]:
        color = "Grayscale8" if "Grayscale8" in caps.colors[unit] else caps.colors[unit][0]
    duplex = f"<scan:Duplex>{'true' if opts.duplex and caps.duplex else 'false'}</scan:Duplex>" if use_feeder else ""
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<scan:ScanSettings xmlns:scan="{NS['scan']}" xmlns:pwg="{NS['pwg']}">
  <pwg:Version>2.0</pwg:Version>
  <scan:Intent>Document</scan:Intent>
  <pwg:ScanRegions><pwg:ScanRegion>
    <pwg:ContentRegionUnits>escl:ThreeHundredthsOfInches</pwg:ContentRegionUnits>
    <pwg:XOffset>0</pwg:XOffset><pwg:YOffset>0</pwg:YOffset>
    <pwg:Width>{width}</pwg:Width><pwg:Height>{height}</pwg:Height>
  </pwg:ScanRegion></pwg:ScanRegions>
  <pwg:InputSource>{'Feeder' if use_feeder else 'Platen'}</pwg:InputSource>
  <scan:ColorMode>{color}</scan:ColorMode>
  <scan:XResolution>{dpi}</scan:XResolution><scan:YResolution>{dpi}</scan:YResolution>
  <pwg:DocumentFormat>image/jpeg</pwg:DocumentFormat>
  <scan:DocumentFormatExt>image/jpeg</scan:DocumentFormatExt>
  {duplex}
</scan:ScanSettings>"""
    return xml.encode(), dpi


# --------------------------------------------------------------------------- escanear

def _create_job(base: str, body: bytes) -> str:
    deadline = time.monotonic() + 60
    while True:
        req = urllib.request.Request(f"{base}/ScanJobs", data=body, method="POST", headers={"Content-Type": "text/xml"})
        try:
            with _open(req) as resp:
                location = resp.headers.get("Location") or ""
            break
        except urllib.error.HTTPError as exc:
            if exc.code == 503 and time.monotonic() < deadline:  # ocupado ou aquecendo a lâmpada
                time.sleep(2)
                continue
            if exc.code == 409:
                raise ScanFailed("O scanner está ocupado com outro trabalho. Espere terminar e tente de novo.") from exc
            raise ScanFailed(f"O scanner recusou o pedido (código {exc.code}). Confira as opções e tente de novo.") from exc
    if not location:
        raise ScanFailed("O scanner não iniciou a digitalização. Tente de novo.")
    return urllib.parse.urljoin(base + "/", location).rstrip("/")


def scan(address: str, opts: ScanOptions) -> list[bytes]:
    from scanner_agent.images import to_jpeg

    base = address.rstrip("/")
    try:
        caps = capabilities(base)
    except Exception as exc:
        raise ScanFailed("Não consegui falar com o scanner na rede. Confira se ele está ligado e no mesmo Wi-Fi.") from exc
    if opts.feeder is None:
        use_feeder = caps.feeder and (not caps.platen or feeder_loaded(base))
    else:
        use_feeder = opts.feeder and caps.feeder
        if opts.feeder and not caps.feeder:
            raise ScanFailed("Este scanner não tem alimentador de folhas. Coloque o documento no vidro.")
    body, dpi = scan_settings(caps, opts, use_feeder)
    job = _create_job(base, body)
    pages: list[bytes] = []
    while len(pages) < opts.max_pages:
        try:
            with _open(f"{job}/NextDocument") as resp:
                pages.append(to_jpeg(resp.read(), dpi))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:  # acabaram as folhas
                break
            if exc.code == 503:
                time.sleep(1)
                continue
            raise ScanFailed(f"O scanner parou no meio (código {exc.code}). Confira se o papel enroscou.") from exc
        if not use_feeder:
            break  # vidro: uma página por vez
    if not pages:
        raise ScanFailed("Nenhuma folha foi lida. Coloque o documento no alimentador ou no vidro e tente de novo.")
    return pages
