import json

import pytest

from app.services import car_public_lookup


def test_normalizes_and_validates_car_number():
    assert car_public_lookup.normalize_car_number(" ba-1234567-abcdef ") == "BA-1234567-ABCDEF"
    assert (
        car_public_lookup.normalize_car_number("BA-2925006-E817.CC3F.22DB.437C.871E.523B.4E66.4CAA")
        == "BA-2925006-E817CC3F22DB437C871E523B4E664CAA"
    )

    with pytest.raises(car_public_lookup.CarPublicLookupError):
        car_public_lookup.normalize_car_number("numero-invalido")


def test_returns_public_geometry_and_metadata(monkeypatch):
    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "features": [
                    {
                        "geometry": {
                            "type": "MultiPolygon",
                            "coordinates": [[[[ -42.0, -14.0 ], [ -42.1, -14.0 ], [ -42.0, -14.1 ], [ -42.0, -14.0 ]]]],
                        },
                        "properties": {
                            "cod_imovel": "BA-1234567-ABCDEF",
                            "municipio": "GUANAMBI",
                            "uf": "BA",
                            "area": "120.45",
                            "status_imovel": "ATIVO",
                        },
                    }
                ]
            }

    class Client:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, *_args, **_kwargs):
            return Response()

    monkeypatch.setattr(car_public_lookup.httpx, "Client", Client)

    result = car_public_lookup.lookup_public_car("BA-1234567.ABCDEF")

    assert result["geometry"]["type"] == "Polygon"
    assert result["name"] == "Imovel rural - Guanambi, BA"
    assert result["location"] == "Guanambi, BA"
    assert result["total_area"] == 120.45
    assert result["status"] == "ATIVO"


def test_rejects_multipart_geometry_that_editor_cannot_preserve(monkeypatch):
    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "features": [
                    {
                        "geometry": {"type": "MultiPolygon", "coordinates": [[], []]},
                        "properties": {},
                    }
                ]
            }

    class Client:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, *_args, **_kwargs):
            return Response()

    monkeypatch.setattr(car_public_lookup.httpx, "Client", Client)

    with pytest.raises(car_public_lookup.CarPublicLookupError, match="perímetro público"):
        car_public_lookup.lookup_public_car("BA-1234567-ABCDEF")


def test_uses_curl_fallback_after_tls_failure(monkeypatch):
    class BrokenClient:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            raise car_public_lookup.httpx.ConnectError("TLS failed")

        def __exit__(self, *_args):
            return False

    class CurlResult:
        returncode = 0
        stderr = ""
        stdout = '{"features": []}'

    monkeypatch.setattr(car_public_lookup.httpx, "Client", BrokenClient)
    monkeypatch.setattr(car_public_lookup.shutil, "which", lambda _name: "/usr/bin/curl")
    monkeypatch.setattr(car_public_lookup.subprocess, "run", lambda *_args, **_kwargs: CurlResult())

    assert car_public_lookup._fetch_public_payload({"request": "GetFeature"}) == {"features": []}


def _make_poly_shp_zip(rings_list: list[list[tuple[float, float]]], temas: list[str]) -> bytes:
    """Constrói um .zip no mesmo formato do portal consulta.car.gov.br (Area_do_Imovel.zip interno com .shp + .dbf)."""
    import io
    import struct
    import zipfile

    # Monta .shp (tipo 5 = Polygon) com N registros
    records_bin = bytearray()
    for rec_num, ring in enumerate(rings_list, start=1):
        xs = [p[0] for p in ring]
        ys = [p[1] for p in ring]
        content = bytearray(struct.pack("<i4dii", 5, min(xs), min(ys), max(xs), max(ys), 1, len(ring)))
        content.extend(struct.pack("<i", 0))
        for x, y in ring:
            content.extend(struct.pack("<dd", x, y))
        records_bin.extend(struct.pack(">ii", rec_num, len(content) // 2))
        records_bin.extend(content)
    total_len_words = (100 + len(records_bin)) // 2
    shp = bytearray(struct.pack(">iiiiiii", 9994, 0, 0, 0, 0, 0, total_len_words))
    shp.extend(struct.pack("<ii", 1000, 5))
    shp.extend(b"\x00" * (100 - len(shp)))
    shp.extend(records_bin)

    # Monta .dbf simples com campos `tema` (40 chars), `status` (4 chars), `tipo` (20 chars)
    fields = [("tema", 40), ("status", 4), ("tipo", 20)]
    rec_len = 1 + sum(fl for _, fl in fields)
    header_len = 32 + 32 * len(fields) + 1
    dbf = bytearray(struct.pack("<BBBBIHH20x", 3, 26, 12, 12, len(temas), header_len, rec_len))
    for fname, flen in fields:
        name_b = fname.encode("ascii")[:11].ljust(11, b"\x00")
        dbf.extend(name_b + b"C" + b"\x00\x00\x00\x00" + bytes([flen, 0]) + b"\x00" * 14)
    dbf.append(0x0D)
    for tema in temas:
        row = b" " + tema.encode("utf-8")[:40].ljust(40, b" ") + b"AT  " + "Imóvel rural".encode("utf-8")[:20].ljust(20, b" ")
        dbf.extend(row)

    inner_buf = io.BytesIO()
    with zipfile.ZipFile(inner_buf, "w") as izf:
        izf.writestr("Area_do_Imovel.shp", bytes(shp))
        izf.writestr("Area_do_Imovel.dbf", bytes(dbf))
    outer_buf = io.BytesIO()
    with zipfile.ZipFile(outer_buf, "w") as ozf:
        ozf.writestr("Area_do_Imovel.zip", inner_buf.getvalue())
    return outer_buf.getvalue()


def test_portal_consulta_car_returns_single_area_do_imovel_without_duplicating_liquida(monkeypatch):
    ring = [(-43.73, -14.08), (-43.67, -14.08), (-43.67, -14.10), (-43.73, -14.10), (-43.73, -14.08)]
    zip_blob = _make_poly_shp_zip([ring, ring], ["Área do Imóvel", "Área Líquida do Imóvel"])

    class FakeResp:
        def __init__(self, *, text="", json_data=None, content=b""):
            self.text = text
            self._json = json_data
            self.content = content

        def raise_for_status(self):
            return None

        def json(self):
            return self._json

    class FakeClient:
        def __init__(self, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, url, **_kwargs):
            if "getDeatilsByIdentifier" in url:
                if "000000" in url:
                    return FakeResp(text="")
                return FakeResp(
                    text='{"idOrigin":1415109}',
                    json_data={
                        "codeProperty": "BA-2907103-DBA85AFE5B7B4705976EAAD15D1C77EA",
                        "idOrigin": 1415109,
                        "nameCity": "Carinhanha",
                        "idState": "BA",
                        "haRegisteredArea": 534.22,
                    },
                )
            assert "getShapeByIdOrigin/1415109" in url
            return FakeResp(content=zip_blob)

    monkeypatch.setattr(car_public_lookup.httpx, "Client", FakeClient)

    res = car_public_lookup.lookup_public_car("BA-2907103-DBA8.5AFE.5B7B.4705.976E.AAD1.5D1C.77EA")
    assert res["geometry"]["type"] == "Polygon"
    assert len(res["geometry"]["coordinates"]) == 1  # não duplicou com Área Líquida!
    assert res["location"] == "Carinhanha, BA"
    assert res["total_area"] == 534.22
    assert res["status"] == "ATIVO"

    with pytest.raises(car_public_lookup.CarPublicLookupError, match="Nenhum imóvel foi encontrado"):
        car_public_lookup.lookup_public_car("BA-2907103-000000000000")


def _theme_zip(name: str, rows: list[tuple[str, str]]) -> bytes:
    import io
    import struct
    import zipfile

    fields = [("tema", 60), ("area", 34)]
    rec_len = 1 + sum(size for _, size in fields)
    dbf = bytearray(struct.pack("<BBBBIHH20x", 3, 26, 12, 12, len(rows), 32 + 32 * len(fields) + 1, rec_len))
    for field, size in fields:
        dbf.extend(field.encode().ljust(11, b"\x00") + b"C" + b"\x00" * 4 + bytes([size, 0]) + b"\x00" * 14)
    dbf.append(0x0D)
    for tema, area in rows:
        dbf.extend(b" " + tema.encode().ljust(60) + area.encode().ljust(34))
    inner, outer = io.BytesIO(), io.BytesIO()
    with zipfile.ZipFile(inner, "w") as zf:
        zf.writestr(f"{name}.dbf", bytes(dbf))
    with zipfile.ZipFile(outer, "w") as zf:
        zf.writestr(f"{name}.zip", inner.getvalue())
    return outer.getvalue()


def test_declared_legal_reserve_and_app_come_from_the_total_row():
    area = car_public_lookup._declared_area
    reserve = _theme_zip("Reserva_Legal", [("Reserva Legal Proposta", "0.3757000000"), ("Área de Reserva Legal Total", "0.3757000000")])
    assert area(reserve, "reserva_legal") == 0.38
    assert area(reserve, "preservacao_permanente") is None  # imóvel sem APP declarada
    many = [(f"APP de Rios {n}", "1.5") for n in range(80)] + [("APP Total", "90.25")]  # o total é a última linha
    assert area(_theme_zip("Area_de_Preservacao_Permanente", many), "preservacao_permanente") == 90.25
    assert area(_theme_zip("Reserva_Legal", [("Averbada", "1"), ("Proposta", "2")]), "reserva_legal") is None  # sem total, não adivinha
    assert area(b"quebrado", "reserva_legal") is None


def _shp(*rings):
    import struct

    body = b""
    for n, ring in enumerate(rings, 1):
        xs, ys = [p[0] for p in ring], [p[1] for p in ring]
        rec = struct.pack("<i4d", 5, min(xs), min(ys), max(xs), max(ys)) + struct.pack("<iii", 1, len(ring), 0) + b"".join(struct.pack("<dd", *p) for p in ring)
        body += struct.pack(">ii", n, len(rec) // 2) + rec
    return struct.pack(">i", 9994) + b"\x00" * 96 + body


def test_reserve_outline_for_the_drawing_is_small_and_not_repeated():
    import io
    import zipfile

    square = [(0.0, 0.0), (0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)]
    long = [(5 + n / 1000, 5.0) for n in range(400)] + [(5.4, 9.0), (5.0, 9.0), (5.0, 5.0)]
    inner, outer = io.BytesIO(), io.BytesIO()
    with zipfile.ZipFile(inner, "w") as zf:
        zf.writestr("Reserva_Legal.shp", _shp(square, square, long))
    with zipfile.ZipFile(outer, "w") as zf:
        zf.writestr("Reserva_Legal.zip", inner.getvalue())
    rings = car_public_lookup._theme_rings(outer.getvalue(), "reserva_legal")
    assert len(rings) == 2 and all(len(r) <= 80 for r in rings)
    assert car_public_lookup._theme_rings(outer.getvalue(), "preservacao_permanente") == []
    assert car_public_lookup._theme_rings(b"quebrado", "reserva_legal") == []


def test_sicar_tls_context_accepts_legacy_cipher_and_still_verifies():
    import ssl

    context = car_public_lookup._sicar_ssl_context()
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    assert "AES256-GCM-SHA384" in {cipher["name"] for cipher in context.get_ciphers()}


def test_car_from_browser_checks_number_and_reads_wfs():
    car = "BA-1234567-ABCDEF"
    square = {"type": "Polygon", "coordinates": [[[-43.0, -13.0], [-42.99, -13.0], [-42.99, -12.99], [-43.0, -12.99], [-43.0, -13.0]]]}
    payload = {"features": [{"geometry": square, "properties": {"cod_imovel": car, "municipio": "Malhada", "uf": "BA", "status_imovel": "AT"}}]}
    data = car_public_lookup.car_from_browser("ba-1234567.abcdef", json.dumps(payload))
    assert data["car_number"] == car and data["status"] == "ATIVO" and data["location"] == "Malhada, BA"

    payload["features"][0]["properties"]["cod_imovel"] = "BA-1234567-OUTRO1"
    with pytest.raises(car_public_lookup.CarPublicLookupError, match="não confere"):
        car_public_lookup.car_from_browser(car, json.dumps(payload))
    with pytest.raises(car_public_lookup.CarPublicLookupError, match="encontrado"):
        car_public_lookup.car_from_browser(car, json.dumps({"features": []}))
    with pytest.raises(car_public_lookup.CarPublicLookupError):
        car_public_lookup.car_from_browser(car, "<html>erro</html>")


def _merge_zips(*parts: bytes) -> bytes:
    import io
    import zipfile

    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as merged:
        for part in parts:
            src = zipfile.ZipFile(io.BytesIO(part))
            for name in src.namelist():
                merged.writestr(name, src.read(name))
    return out.getvalue()


def portal_car_zip() -> bytes:
    """Arquivo como o que a pessoa baixa no portal do CAR: um .zip por tema dentro do .zip."""
    ring = [(-43.0, -13.0), (-42.99, -13.0), (-42.99, -12.99), (-43.0, -12.99), (-43.0, -13.0)]
    return _merge_zips(
        _make_poly_shp_zip([ring, ring], ["Área do Imóvel", "Área Líquida do Imóvel"]),
        _theme_zip("Reserva_Legal", [("Reserva Legal Proposta", "20.5"), ("Área de Reserva Legal Total", "20.5")]),
        _theme_zip("Area_de_Preservacao_Permanente", [("APP Total", "3.25")]),
    )


def test_reads_the_zip_downloaded_from_the_car_portal():
    data = car_public_lookup.read_car_zip(portal_car_zip())
    assert data["geometry"]["type"] in ("Polygon", "MultiPolygon") and data["status"] == "ATIVO"
    assert data["legal_reserve_ha"] == 20.5 and data["app_ha"] == 3.25 and data["source"] == "Arquivo do CAR"
    # shapefile comum segue o caminho de sempre; arquivo que não é .zip também
    assert car_public_lookup.read_car_zip(_theme_zip("Talhoes", [("a", "1")])) is None
    assert car_public_lookup.read_car_zip(b"nao e zip") is None
    from app.services import area_analysis
    assert area_analysis.parse_upload("car.zip", portal_car_zip())["type"] in ("Polygon", "MultiPolygon")
