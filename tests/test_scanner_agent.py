import base64
import io
import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from PIL import Image

from app.services import scanner_catalog as sc
from scanner_agent import config, devices
from scanner_agent.backends import ScanFailed, ScanOptions, escl, usb
from scanner_agent.pairing import Pairing
from scanner_agent.server import Agent, make_server

ORIGIN = "https://sisfarm.com.br"


def jpeg(dpi=None) -> bytes:
    out = io.BytesIO()
    kwargs = {"dpi": (dpi, dpi)} if dpi else {}
    Image.new("L", (40, 60), 200).save(out, "JPEG", **kwargs)
    return out.getvalue()


def test_usb_vendors_match_the_server_catalog():
    assert config.SCANNER_USB_VENDORS == {v for b in sc.brands() for v in b.usb_vendor_ids}


def test_agent_does_not_load_the_web_app():
    import ast
    from pathlib import Path

    for path in Path("scanner_agent").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert not any(n.split(".")[0] in {"app", "fastapi", "sqlalchemy"} for n in names), path


# --------------------------------------------------------------------------- USB

def test_usb_on_mac_keeps_only_scanners():
    data = {"SPUSBHostDataType": [{"_name": "USB 3.1 Bus", "_items": [
        {"_name": "iPhone", "USBDeviceKeyVendorID": "0x05ac", "USBDeviceKeyProductID": "0x12a8"},
        {"_name": "Hub", "USBDeviceKeyVendorID": "0x05e3", "_items": [
            {"_name": "Smart Tank 510 series", "USBDeviceKeyVendorID": "0x03f0", "USBDeviceKeyProductID": "0x1954",
             "USBDeviceKeyVendorName": "HP", "USBKeyLocationID": "0x00144000"}]}]}]}
    found = usb._only_scanners(usb.parse_mac(data))
    assert [(d["usb_vendor_id"], d["usb_product_id"], d["manufacturer"]) for d in found] == [("03f0", "1954", "HP")]
    got = sc.identify(found, "mac")  # aparelho conferido: código USB dá certeza
    assert got["devices"][0]["model"]["id"] == "hp-smart-tank-517" and got["devices"][0]["confidence"] == 1.0
    assert got["devices"][0]["needs_driver"]


def test_usb_on_windows_merges_interfaces():
    rows = [{"Name": "KODAK i940", "Manufacturer": "Kodak Alaris", "DeviceID": "USB\\VID_29CC&PID_4D10\\5&1"},
            {"Name": "KODAK i940", "DeviceID": "USB\\VID_29CC&PID_4D10&MI_00\\6&2"},
            {"Name": "Mouse", "DeviceID": "USB\\VID_046D&PID_C077\\5&3"}]
    found = usb._only_scanners(usb.parse_windows(rows))
    assert len(found) == 1 and found[0]["usb_vendor_id"] == "29cc" and found[0]["name"] == "KODAK i940"
    assert usb.parse_windows({"Name": "x", "DeviceID": "PCI\\VEN_1"}) == []


# --------------------------------------------------------------------------- eSCL com scanner simulado

CAPS = """<?xml version="1.0" encoding="UTF-8"?>
<scan:ScannerCapabilities xmlns:scan="http://schemas.hp.com/imaging/escl/2011/05/03" xmlns:pwg="http://www.pwg.org/schemas/2010/12/sm">
 <pwg:MakeAndModel>Smart Tank 510 series</pwg:MakeAndModel><scan:Manufacturer>HP</scan:Manufacturer>
 <scan:Platen><scan:PlatenInputCaps><scan:MaxWidth>2550</scan:MaxWidth><scan:MaxHeight>3508</scan:MaxHeight>
  <scan:SettingProfiles><scan:SettingProfile><scan:ColorModes><scan:ColorMode>Grayscale8</scan:ColorMode><scan:ColorMode>RGB24</scan:ColorMode></scan:ColorModes>
  <scan:SupportedResolutions><scan:DiscreteResolutions>
   <scan:DiscreteResolution><scan:XResolution>200</scan:XResolution><scan:YResolution>200</scan:YResolution></scan:DiscreteResolution>
   <scan:DiscreteResolution><scan:XResolution>300</scan:XResolution><scan:YResolution>300</scan:YResolution></scan:DiscreteResolution>
  </scan:DiscreteResolutions></scan:SupportedResolutions></scan:SettingProfile></scan:SettingProfiles></scan:PlatenInputCaps></scan:Platen>
 {adf}
</scan:ScannerCapabilities>"""
ADF = """<scan:Adf><scan:AdfSimplexInputCaps><scan:MaxWidth>2550</scan:MaxWidth><scan:MaxHeight>4200</scan:MaxHeight>
  <scan:SettingProfiles><scan:SettingProfile><scan:SupportedResolutions><scan:DiscreteResolutions>
   <scan:DiscreteResolution><scan:XResolution>300</scan:XResolution></scan:DiscreteResolution></scan:DiscreteResolutions></scan:SupportedResolutions>
  </scan:SettingProfile></scan:SettingProfiles></scan:AdfSimplexInputCaps><scan:AdfDuplexInputCaps/></scan:Adf>"""


@pytest.fixture
def fake_escl():
    state = {"adf": True, "sheets": 3, "busy": 1, "jobs": [], "loaded": True}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body=b"", headers=None):
            self.send_response(code)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/eSCL/ScannerCapabilities":
                return self._send(200, CAPS.format(adf=ADF if state["adf"] else "").encode())
            if self.path == "/eSCL/ScannerStatus":
                adf = "<scan:AdfState>ScannerAdfLoaded</scan:AdfState>" if state["loaded"] else ""
                return self._send(200, f'<scan:ScannerStatus xmlns:scan="{escl.NS["scan"]}">{adf}</scan:ScannerStatus>'.encode())
            if self.path == "/eSCL/ScanJobs/1/NextDocument":
                if state["sheets"] <= 0:
                    return self._send(404)
                state["sheets"] -= 1
                return self._send(200, jpeg())
            self._send(404)

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if state["busy"]:
                state["busy"] -= 1
                return self._send(503)
            state["jobs"].append(body.decode())
            self._send(201, headers={"Location": "/eSCL/ScanJobs/1"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}/eSCL", state
    server.shutdown()


def test_escl_feeder_reads_every_sheet_after_waiting_for_the_lamp(fake_escl, monkeypatch):
    monkeypatch.setattr(escl.time, "sleep", lambda s: None)
    base, state = fake_escl
    pages = escl.scan(base, ScanOptions(dpi=300, duplex=True))
    assert len(pages) == 3 and all(Image.open(io.BytesIO(p)).info["dpi"] == (300, 300) for p in pages)
    job = state["jobs"][0]
    assert "<pwg:InputSource>Feeder</pwg:InputSource>" in job and "<scan:Duplex>true</scan:Duplex>" in job
    assert "<pwg:Width>2480</pwg:Width>" in job and "Grayscale8" in job


def test_escl_platen_reads_one_page_at_nearest_resolution(fake_escl):
    base, state = fake_escl
    state.update(adf=False, busy=0)
    pages = escl.scan(base, ScanOptions(dpi=250, color="pb"))
    job = state["jobs"][0]
    assert len(pages) == 1 and "<pwg:InputSource>Platen</pwg:InputSource>" in job
    assert "<scan:XResolution>200</scan:XResolution>" in job and "Grayscale8" in job  # sem preto e branco: cinza
    assert "Duplex" not in job
    with pytest.raises(ScanFailed, match="não tem alimentador"):
        escl.scan(base, ScanOptions(feeder=True))


def test_escl_refuses_addresses_outside_the_local_network():
    with pytest.raises(ScanFailed, match="rede local"):
        escl._open("http://8.8.8.8/eSCL/ScannerCapabilities")
    assert escl._is_local("http://HP0A1B2C3D4E5F.local:8080/eSCL") and escl._is_local("https://192.168.0.20/eSCL")


# --------------------------------------------------------------------------- servidor local

@pytest.fixture
def agent_server(tmp_path):
    answers = []
    scans = []

    def fake_scan(source, address, opts):
        scans.append((source, address, opts))
        if address == "trava":
            gate.wait(5)
        return [jpeg(300), jpeg(300)]

    gate = threading.Event()
    agent = Agent(Pairing(tmp_path / "sites.json", ask=lambda q: answers.pop(0) if answers else False),
                  discover=lambda: [{"source": "escl", "name": "HP Smart Tank 510 series", "address": "http://192.168.0.20:8080/eSCL"}],
                  scan=fake_scan, origins=frozenset({ORIGIN}))
    server = make_server(agent, 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]

    def call(path, method="GET", body=None, origin=ORIGIN, token=None, host=None, headers=None):
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method,
                                     data=json.dumps(body).encode() if body is not None else None)
        req.add_header("Host", host or f"127.0.0.1:{port}")
        if origin:
            req.add_header("Origin", origin)
        if token:
            req.add_header("X-Scanner-Token", token)
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, json.loads(raw) if raw else {}, resp.headers
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            return exc.code, json.loads(raw) if raw else {}, exc.headers

    yield call, answers, scans, gate
    gate.set()
    server.shutdown()


def test_only_sisfarm_origin_and_local_host(agent_server):
    call, *_ = agent_server
    assert call("/status", origin="https://site-qualquer.com")[0] == 403
    assert call("/status", origin=None)[0] == 403
    assert call("/status", host="ataque.com:47920")[0] == 403  # DNS rebinding
    code, data, headers = call("/status")
    assert code == 200 and data["app"] == "sisfarm-scanner" and not data["paired"]
    assert headers["Access-Control-Allow-Origin"] == ORIGIN


def test_preflight_allows_private_network_from_the_site(agent_server):
    call, *_ = agent_server
    code, _, headers = call("/escanear", method="OPTIONS", headers={"Access-Control-Request-Private-Network": "true",
                                                                     "Access-Control-Request-Method": "POST"})
    assert code == 204 and headers["Access-Control-Allow-Private-Network"] == "true"
    assert "X-Scanner-Token" in headers["Access-Control-Allow-Headers"]
    assert call("/escanear", method="OPTIONS", origin="https://outro.com")[0] == 403


def test_pairing_then_list_and_scan(agent_server):
    call, answers, scans, _ = agent_server
    assert call("/scanners")[0] == 401
    answers.append(False)
    assert call("/parear", "POST", {})[0] == 403  # a pessoa não permitiu
    answers.append(True)
    code, data, _ = call("/parear", "POST", {})
    token = data["token"]
    assert code == 200 and call("/status")[1]["paired"]
    assert call("/scanners", token="errada")[0] == 401
    devices_found = call("/scanners", token=token)[1]["devices"]
    assert devices_found[0]["source"] == "escl"
    code, data, _ = call("/escanear", "POST", {"source": "escl", "address": "http://192.168.0.20:8080/eSCL", "dpi": 9999,
                                               "color": "roxo", "duplex": 1}, token=token)
    assert code == 200 and data["count"] == 2 and base64.b64decode(data["pages"][0])[:3] == b"\xff\xd8\xff"
    opts = scans[0][2]
    assert (opts.dpi, opts.color, opts.duplex, opts.feeder) == (600, "cinza", True, None)


def test_one_scan_at_a_time(agent_server):
    call, answers, _, gate = agent_server
    answers.append(True)
    token = call("/parear", "POST", {})[1]["token"]
    first = threading.Thread(target=call, args=("/escanear", "POST", {"source": "twain", "address": "trava"}), kwargs={"token": token})
    first.start()
    import time
    for _ in range(50):
        code, data, _ = call("/escanear", "POST", {"source": "twain", "address": "outro"}, token=token)
        if code == 409:
            break
        time.sleep(0.05)
    assert code == 409 and "andamento" in data["message"]
    gate.set()
    first.join(5)


def test_devices_scan_refuses_usb_only_and_unknown_routes():
    with pytest.raises(ScanFailed):
        devices.scan("usb", "x", ScanOptions(), modules={"usb": usb})
    with pytest.raises(ScanFailed):
        devices.scan("twain", "x", ScanOptions(), modules={"usb": usb})


def test_discover_survives_a_broken_route():
    class Broken:
        @staticmethod
        def discover():
            raise RuntimeError("driver quebrado")

    class Good:
        @staticmethod
        def discover():
            return [{"source": "wia", "name": "HP"}]

    assert devices.discover(modules={"a": Broken, "b": Good}) == [{"source": "wia", "name": "HP"}]
