"""Clientes, imóveis e laudos salvos da Análise de área (regras usadas pelas rotas)."""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session, undefer

from app.models.area_record import AreaClient, AreaProperty, AreaPropertyDocument, AreaSavedReport
from app.services.document_reader import read_document
from app.services.property_names import format_name

INCRA_CCIR_PORTAL_URL = "https://sncr.serpro.gov.br/ccir/emissao"
RFB_CND_ITR_PORTAL_URL = "https://servicos.receitafederal.gov.br/servico/certidoes/#/home/cib"
MAX_PROPERTY_DOC_PDF_BYTES = 10 * 1024 * 1024


class AreaRecordError(ValueError):
    """Erro com mensagem pronta para mostrar ao usuário."""


def _clean(value: Any, limit: int) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()[:limit]


def digits(value: Any) -> str:
    return re.sub(r"\D", "", str(value or ""))


def fmt_ccir(value: Any) -> str:
    """Máscara do código do imóvel no INCRA, só para mostrar (no banco ele fica só com os números): 000.000.000.000-0."""
    d = digits(value)
    return f"{d[0:3]}.{d[3:6]}.{d[6:9]}.{d[9:12]}-{d[12]}" if len(d) == 13 else str(value or "").strip()


def fmt_document(doc: str) -> str:
    d = digits(doc)
    if len(d) == 11:
        return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}"
    if len(d) == 14:
        return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"
    return d


def fmt_ha(value: float | None, places: int = 2) -> str:
    """Imóvel e cessão usam 4 casas (150,4322 ha), como os cartórios pedem; o resto, 2."""
    if value is None:
        return ""
    return f"{value:,.{places}f}".replace(",", "X").replace(".", ",").replace("X", ".") + " ha"


def parse_ha(value: Any, label: str) -> float | None:
    """Área digitada em pt-BR ("1.234,56") ou número; vazio vira None."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    else:
        raw = re.sub(r"\s|ha$", "", str(value).strip().lower())
        if not raw:
            return None
        if "," in raw:
            raw = raw.replace(".", "").replace(",", ".")
        try:
            number = float(raw)
        except ValueError as exc:
            raise AreaRecordError(f"Confira a {label}. Use só números, como 37,3045.") from exc
    if not 0 <= number < 10_000_000:
        raise AreaRecordError(f"Confira a {label}. O valor parece errado.")
    return round(number, 4)


_PARCEL_KEYS = {"name": 40, "registration": 60, "book": 20, "sheet": 20, "date": 10, "office": 180}


def clean_parcels(value: Any) -> list[dict]:
    """Matrícula de cada parcela do imóvel (nome, matrícula, livro, folha, data do registro, cartório)."""
    import json

    if isinstance(value, str):
        try:
            value = json.loads(value or "[]")
        except ValueError:
            raise AreaRecordError("Não consegui ler as matrículas. Atualize a página e tente de novo.") from None
    out = []
    for item in (value or [])[:30]:
        if not isinstance(item, dict):
            continue
        row = {k: _clean(item.get(k), n) for k, n in _PARCEL_KEYS.items()}
        if row["registration"]:
            out.append(row)
    return out


_REGISTRY_FORM = {"registration_book": "book", "registration_sheet": "sheet", "registration_date": "date"}


def _main_parcel(prop: AreaProperty, registration: str = "", create: bool = False) -> tuple[list[dict], dict | None]:
    """A linha das matrículas que corresponde à matrícula informada (ou à principal do imóvel)."""
    rows = [dict(r) for r in (prop.parcels or []) if isinstance(r, dict)]
    num = digits(registration or prop.registration or "")
    row = next((r for r in rows if num and digits(r.get("registration")) == num), None)
    if row is None and len(rows) == 1 and not registration:
        row = rows[0]
    if row is None and create and (registration or prop.registration):
        row = {k: "" for k in _PARCEL_KEYS}
        row.update(registration=_clean(registration or prop.registration, 60), office=_clean(prop.registry_office, 180))
        principal = not registration or not prop.registration or digits(registration) == digits(prop.registration)
        rows.insert(0, row) if principal else rows.append(row)  # outra matrícula do mesmo imóvel vira mais uma parcela
    return rows, row


def registry_fields(prop: AreaProperty) -> dict[str, str]:
    """Livro, folha e data do registro da matrícula principal (vão no cadastro e no contrato de cessão)."""
    _, row = _main_parcel(prop)
    return {form: str((row or {}).get(key) or "") for form, key in _REGISTRY_FORM.items()}


def fill_registry(prop: AreaProperty, *, registration: str = "", book: str = "", sheet: str = "", date: str = "", office: str = "",
                  only_empty: bool = True) -> bool:
    """Guarda livro, folha, data do registro e cartório na linha da matrícula. Vindo da leitura de uma certidão,
    só preenche o que ainda está vazio (o que a pessoa digitou não é trocado). Devolve se mudou algo."""
    values = {"book": book, "sheet": sheet, "date": date, "office": office}
    values = {k: _clean(v, _PARCEL_KEYS[k]) for k, v in values.items() if v is not None}
    if not any(values.values()) and only_empty:
        return False
    rows, row = _main_parcel(prop, registration, create=True)
    if row is None:
        return False
    changed = False
    for key, value in values.items():
        if key == "office" and not value:
            continue
        if only_empty and (row.get(key) or not value):
            continue
        if row.get(key, "") != value:
            row[key] = value
            changed = True
    if changed:
        prop.parcels = clean_parcels(rows) or None
    return changed


def fill_registry_from_certidao(prop: AreaProperty, leitura: dict | None) -> bool:
    """O que a certidão de inteiro teor trouxe (matrícula, livro, folha, data do registro e cartório) entra no cadastro
    do imóvel só onde ainda está vazio. A data do registro é a do ato que transmitiu o imóvel aos proprietários atuais."""
    r = leitura or {}
    mat = str(r.get("matricula") or "").strip()
    if not mat:
        return False
    changed = False
    if not prop.registration:
        prop.registration = _clean(mat, 120)
        changed = True
    if not prop.registry_office and r.get("cartorio"):
        prop.registry_office = _clean(r.get("cartorio"), 180)
        changed = True
    conhecidas = {digits(x) for x in re.findall(r"\d[\d.]*", prop.registration or "")}
    conhecidas |= {digits(p.get("registration")) for p in (prop.parcels or []) if isinstance(p, dict)}
    if digits(mat) not in conhecidas:  # leitura não cria matrícula nova no imóvel: uma leitura errada virava 2ª matrícula no laudo
        return changed
    data = str((r.get("transmissao") or {}).get("data") or "")
    return fill_registry(prop, registration=mat, book=str(r.get("livro") or ""), sheet=str(r.get("folha") or ""),
                         date=data if re.fullmatch(r"\d{2}/\d{2}/\d{4}", data) else "", office=str(r.get("cartorio") or "")) or changed


def clean_activities(value: Any) -> str | None:
    from app.services.livestock import ACTIVITY_CODES

    picked = {part.strip() for part in str(value or "").split(",")}
    return ",".join(code for code in ACTIVITY_CODES if code in picked) or None


def activities_label(value: str | None) -> str:
    from app.services.livestock import ACTIVITY_LABELS

    return " e ".join(ACTIVITY_LABELS[code] for code in str(value or "").split(",") if code in ACTIVITY_LABELS)


class Scope:
    """Quem enxerga os registros: a organização e quem criou (cada usuário vê só o que ele criou)."""

    __slots__ = ("org_id", "owner")

    def __init__(self, org_id: int | None, owner: str):
        self.org_id = org_id
        self.owner = (owner or "").strip().lower()


def _org(scope: Any) -> int | None:
    return scope.org_id if isinstance(scope, Scope) else scope


def _org_filter(query, model, org_id: Any):
    org = _org(org_id)
    query = query.filter(model.organization_id.is_(None) if org is None else model.organization_id == org)
    if isinstance(org_id, Scope):
        query = query.filter(func.lower(model.created_by) == org_id.owner)
    return query


# --------------------------------------------------------------------------- clientes

def list_clients(db: Session, org_id: int | None) -> list[AreaClient]:
    return _org_filter(db.query(AreaClient), AreaClient, org_id).order_by(func.lower(AreaClient.name)).all()


def get_client(db: Session, org_id: int | None, client_id: Any) -> AreaClient | None:
    try:
        cid = int(client_id)
    except (TypeError, ValueError):
        return None
    return _org_filter(db.query(AreaClient), AreaClient, org_id).filter(AreaClient.id == cid).first()


ADDRESS_FIELDS = {"street": 180, "number": 20, "complement": 120, "district": 120, "city": 120, "reference": 180}


def _save_address(client: AreaClient, data: dict) -> None:
    """Grava o endereço, todo opcional. Tela que não mostra o endereço não manda os campos e não apaga o que havia."""
    from app.services.ibge_municipalities import get_state_name

    if not any(key in data for key in (*ADDRESS_FIELDS, "postal_code", "state")):
        return
    cep = digits(data.get("postal_code"))
    if cep and len(cep) != 8:
        raise AreaRecordError("O CEP tem 8 números. Confira ou deixe em branco.")
    state = _clean(data.get("state"), 2).upper()
    if state and not get_state_name(state):
        raise AreaRecordError("Confira o estado do endereço.")
    client.postal_code = f"{cep[:5]}-{cep[5:]}" if cep else None
    client.state = state or None
    for key, size in ADDRESS_FIELDS.items():
        setattr(client, key, _clean(data.get(key), size) or None)


def address_label(c: AreaClient) -> str:
    """"Avenida Olívia Flores, 1200, Sala 3 · Candeias · Vitória da Conquista, BA · CEP 45028-610"."""
    line = ", ".join(filter(None, [c.street, c.number, c.complement]))
    place = ", ".join(filter(None, [c.city, c.state]))
    return " · ".join(filter(None, [line, c.district, place, f"CEP {c.postal_code}" if c.postal_code else ""]))


def default_city(db: Session, scope: Any) -> tuple[str, str]:
    """(cidade, UF) de onde começar a busca de endereço: a do último cliente com endereço ou a do último imóvel."""
    from app.services.ibge_municipalities import parse_location_uf_city

    client = _org_filter(db.query(AreaClient), AreaClient, scope).filter(AreaClient.city.isnot(None), AreaClient.state.isnot(None)).order_by(AreaClient.id.desc()).first()
    if client:
        return client.city, client.state
    for (location,) in _org_filter(db.query(AreaProperty.location), AreaProperty, scope).order_by(AreaProperty.id.desc()).limit(10):
        uf, city = parse_location_uf_city(location)
        if uf and city:
            return city, uf
    return "", ""


def _parse_birth_date(value: Any) -> str | None:
    """Aceita DD/MM/AAAA ou YYYY-MM-DD e devolve YYYY-MM-DD (ou None se vazio)."""
    raw = str(value or "").strip()
    if not raw:
        return None
    m_br = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", raw)
    if m_br:
        d, mo, y = int(m_br.group(1)), int(m_br.group(2)), int(m_br.group(3))
    else:
        m_iso = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", raw)
        if not m_iso:
            raise AreaRecordError("Confira a data de nascimento (use DD/MM/AAAA).")
        y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
    from datetime import date

    try:
        dt = date(y, mo, d)
    except ValueError as exc:
        raise AreaRecordError("Data de nascimento inválida.") from exc
    if y < 1900 or dt > date.today():
        raise AreaRecordError("Confira a data de nascimento informada.")
    return dt.isoformat()


def fmt_birth_date(iso: str | None) -> str:
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", str(iso or "").strip())
    return f"{m.group(3)}/{m.group(2)}/{m.group(1)}" if m else ""


# Documento de identificação do cliente: o que cada tipo tem além do número. A tela usa a mesma lista (DOCS em sisgeo_imovel.js).
ID_DOC_TYPES: dict[str, tuple[str, frozenset[str]]] = {
    "cnh": ("CNH", frozenset({"expiry", "rg", "issuer"})),
    "rg": ("RG", frozenset({"issuer"})),
    "cin": ("CIN", frozenset({"expiry", "issuer"})),
    "passaporte": ("Passaporte", frozenset({"expiry"})),
    "rnm": ("RNM", frozenset({"expiry"})),
    "profissional": ("Carteira profissional", frozenset({"issuer"})),
}
_UFS = frozenset("AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split())


def clean_issuer(issuer: Any, state: Any = "") -> tuple[str, str]:
    """"SSP/BA" ou "SSP BA" vira ("SSP", "BA"); estado desconhecido sai vazio."""
    uf = re.sub(r"[^A-Za-z]", "", str(state or "")).upper()
    uf = uf if uf in _UFS else ""
    org = re.sub(r"[^A-Z0-9/ .-]", "", _clean(issuer, 40).upper()).strip(" /.-")
    m = re.fullmatch(r"(.+?)[\s/.-]+([A-Z]{2})", org)
    if m and m[2] in _UFS and uf in ("", m[2]):
        org, uf = m[1].strip(" /.-"), m[2]
    return org[:20], uf


def parse_expiry(value: Any) -> str | None:
    """DD/MM/AAAA ou YYYY-MM-DD para YYYY-MM-DD; None se vazio."""
    from datetime import date

    raw = str(value or "").strip()
    if not raw:
        return None
    br = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", raw)
    iso = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", raw)
    try:
        dt = date(int(br[3]), int(br[2]), int(br[1])) if br else date(*map(int, iso.groups())) if iso else None
    except ValueError:
        dt = None
    if dt is None or not 1950 <= dt.year <= 2100:
        raise AreaRecordError("Confira a validade do documento (use DD/MM/AAAA).")
    return dt.isoformat()


def _save_id_doc(client: AreaClient, data: dict) -> None:
    """Grava só o que o tipo escolhido tem. Sem tipo, não sobra nada guardado."""
    if "id_doc_type" not in data:
        return
    kind = str(data.get("id_doc_type") or "").strip().lower()
    if kind and kind not in ID_DOC_TYPES:
        raise AreaRecordError("Escolha o tipo do documento na lista.")
    has = ID_DOC_TYPES[kind][1] if kind else frozenset()
    issuer, state = clean_issuer(data.get("id_doc_issuer"), data.get("id_doc_issuer_state")) if "issuer" in has else ("", "")
    client.id_doc_expiry = parse_expiry(data.get("id_doc_expiry")) if "expiry" in has else None
    client.id_doc_type = kind or None
    client.id_doc_number = (_clean(data.get("id_doc_number"), 30) or None) if kind else None
    client.id_doc_rg = (_clean(data.get("id_doc_rg"), 30) or None) if "rg" in has else None
    client.id_doc_issuer, client.id_doc_issuer_state = issuer or None, state or None


def save_client(db: Session, org_id: int | None, data: dict, user_email: str = "", client_id: Any = None) -> AreaClient:
    name = _clean(data.get("name"), 160)
    if len(name) < 2:
        raise AreaRecordError("Informe o nome do cliente.")
    doc = digits(data.get("document"))
    if doc and len(doc) not in (11, 14):
        raise AreaRecordError("O CPF tem 11 números e o CNPJ tem 14. Confira o documento.")
    email = _clean(data.get("email"), 160)
    if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise AreaRecordError("Confira o e-mail do cliente.")
    birth_date_provided = "birth_date" in data
    parsed_birth = _parse_birth_date(data.get("birth_date")) if birth_date_provided else None
    if client_id:
        client = get_client(db, org_id, client_id)
        if client is None:
            raise AreaRecordError("Não achei esse cliente. Atualize a página e tente de novo.")
    else:
        client = AreaClient(organization_id=_org(org_id), created_by=user_email)
        db.add(client)
    client.name = name
    client.document = doc
    if birth_date_provided:
        client.birth_date = parsed_birth
    client.phone = _clean(data.get("phone"), 30)
    client.email = email
    client.notes = str(data.get("notes") or "").strip()[:1500]
    _save_id_doc(client, data)
    _save_address(client, data)
    if "marital_status" in data:
        from app.services.area_cessions import MARITAL

        marital = _clean(data.get("marital_status"), 30)
        if marital and marital not in MARITAL:
            raise AreaRecordError("Escolha o estado civil na lista.")
        client.marital_status = marital or None
    if "spouse_name" in data:
        client.spouse_name = _clean(data.get("spouse_name"), 160) or None
    db.flush()
    return client


def delete_client(db: Session, org_id: int | None, client_id: Any) -> None:
    client = get_client(db, org_id, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    from app.services import area_client_files, area_livestock, area_production

    area_livestock.delete_for_client(db, client.id)
    area_production.delete_for_client(db, client.id)
    area_client_files.delete_for_client(db, client.id)
    db.delete(client)


def client_dict(c: AreaClient, counts: dict | None = None) -> dict:
    counts = counts or {}
    return {
        "id": c.id, "name": c.name, "document": c.document, "document_label": fmt_document(c.document),
        "birth_date": c.birth_date or "", "birth_date_label": fmt_birth_date(c.birth_date),
        **{key: getattr(c, key) or "" for key in ("id_doc_type", "id_doc_number", "id_doc_rg", "id_doc_issuer", "id_doc_issuer_state")},
        "id_doc_expiry": fmt_birth_date(c.id_doc_expiry),
        "phone": c.phone or "", "email": c.email or "", "notes": c.notes or "",
        "marital_status": c.marital_status or "", "spouse_name": c.spouse_name or "",
        **{key: getattr(c, key) or "" for key in ("postal_code", "state", *ADDRESS_FIELDS)}, "address_label": address_label(c),
        "properties": counts.get("properties", {}).get(c.id, 0), "reports": counts.get("reports", {}).get(c.id, 0),
    }


# --------------------------------------------------------------------------- imóveis

def list_properties(db: Session, org_id: int | None) -> list[AreaProperty]:
    return _org_filter(db.query(AreaProperty), AreaProperty, org_id).order_by(AreaProperty.normalized_name, AreaProperty.id).all()


def get_property(db: Session, org_id: int | None, prop_id: Any) -> AreaProperty | None:
    try:
        pid = int(prop_id)
    except (TypeError, ValueError):
        return None
    return _org_filter(db.query(AreaProperty), AreaProperty, org_id).filter(AreaProperty.id == pid).first()


_TEXT_FIELDS = {"ccir_number": 80, "itr_number": 100, "registry_office": 180}
_AREA_FIELDS = {"declared_area_ha": "área total", "legal_reserve_ha": "reserva legal", "app_ha": "área de APP"}


def save_property(db: Session, org_id: int | None, data: dict, user_email: str = "", prop_id: Any = None, perimeter: dict | None = None) -> AreaProperty:
    """Grava o imóvel. `perimeter` (de describe_perimeter) troca o desenho guardado quando vem.

    Num imóvel que já existe, só muda o que veio em `data`: a edição é por partes e o resto fica como está."""
    name = _clean(data.get("name"), 160)
    if len(name) < 2 and ("name" in data or not prop_id):
        raise AreaRecordError("Informe o nome do imóvel.")
    areas = {key: parse_ha(data.get(key), label) for key, label in _AREA_FIELDS.items() if key in data}
    client_id = data.get("client_id")
    client = get_client(db, org_id, client_id) if client_id not in (None, "", "0", 0) else None
    if client_id not in (None, "", "0", 0) and client is None:
        raise AreaRecordError("Não achei o cliente escolhido. Atualize a página e tente de novo.")
    if prop_id:
        prop = get_property(db, org_id, prop_id)
        if prop is None:
            raise AreaRecordError("Não achei esse imóvel. Atualize a página e tente de novo.")
    else:
        prop = AreaProperty(organization_id=_org(org_id), created_by=user_email)
        db.add(prop)
    if name:
        prop.name = name
    if "client_id" in data:
        prop.client_id = client.id if client else None
    if "location" in data:
        prop.location = _clean(data.get("location"), 160)
    if "car_number" in data:
        prop.car_number = _clean(data.get("car_number"), 80).upper()
    if "registration" in data:
        antes, prop.registration = prop.registration or "", _clean(data.get("registration"), 120)
        rows = [dict(r) for r in (prop.parcels or []) if isinstance(r, dict)]
        if len(rows) == 1 and antes and digits(rows[0].get("registration")) == digits(antes) and prop.registration:
            rows[0]["registration"] = _clean(prop.registration, 60)  # a matrícula trocada no cadastro vale também para o contrato
            prop.parcels = rows
    if "notes" in data:
        prop.notes = str(data.get("notes") or "").strip()[:1500]
    if "access_route" in data:
        prop.access_route = str(data.get("access_route") or "").strip()[:800] or None
    if "parcels" in data:
        prop.parcels = clean_parcels(data.get("parcels")) or None
    for key, limit in _TEXT_FIELDS.items():
        if key in data:
            val = digits(data.get(key))[:limit] if key == "ccir_number" else _clean(data.get(key), limit)  # CCIR só com os números; a pontuação é da tela
            setattr(prop, key, val or None)
    if any(k in data for k in _REGISTRY_FORM):
        if data.get("registration_date") and not re.fullmatch(r"\d{2}/\d{2}/\d{4}", str(data.get("registration_date")).strip()):
            raise AreaRecordError("Confira a data do registro (dd/mm/aaaa).")
        fill_registry(prop, only_empty=False, **{key: str(data.get(form) or "").strip() for form, key in _REGISTRY_FORM.items() if form in data})
    for key, number in areas.items():
        setattr(prop, key, number or None)
    if "activities" in data:
        prop.activities = clean_activities(data.get("activities"))
    if str(data.get("sisfarm_farm_id") or "").strip():  # trazido do SiSFarm: guarda de qual fazenda veio
        from app.services.area_sisfarm_import import farm_id_of

        prop.sisfarm_farm_id = farm_id_of(db, org_id, data.get("sisfarm_farm_id"))
    if perimeter:
        set_perimeter(prop, perimeter)
    db.flush()
    _link_analysis(db, org_id, prop)
    return prop


def _link_analysis(db: Session, scope: Any, prop: AreaProperty) -> None:
    if isinstance(scope, Scope):
        from app.services import sisgeo_saved

        sisgeo_saved.link(db, scope, prop)


def set_perimeter(prop: AreaProperty, perimeter: dict) -> None:
    prop.geometry = perimeter.get("geometry")
    area = perimeter.get("area_ha")
    if not area and prop.geometry:
        from app.services.area_analysis import geometry_area_ha, normalize_geometry

        try:
            area = geometry_area_ha(normalize_geometry(prop.geometry))
        except Exception:
            area = None
    prop.area_ha = round(float(area or 0), 4) or None
    prop.geometry_source = _clean(perimeter.get("source"), 160)
    if not prop.location and perimeter.get("location"):
        prop.location = _clean(perimeter.get("location"), 160)
    if not prop.car_number and perimeter.get("car_number"):
        prop.car_number = _clean(perimeter.get("car_number"), 80).upper()


def delete_property(db: Session, org_id: int | None, prop_id: Any) -> None:
    prop = get_property(db, org_id, prop_id)
    if prop is None:
        raise AreaRecordError("Não achei esse imóvel. Atualize a página.")
    from app.services import area_glebas, area_livestock, sisgeo_saved

    area_glebas.delete_for_property(db, prop.id)
    area_livestock.unlink_property(db, prop.id)
    sisgeo_saved.unlink(db, prop.id)
    db.delete(prop)


def property_dict(p: AreaProperty, clients: dict[int, AreaClient] | None = None, reports: dict | None = None, analyses: dict | None = None) -> dict:
    client = (clients or {}).get(p.client_id) if p.client_id else None
    return {
        "id": p.id, "name": p.name, "client_id": p.client_id, "client_name": client.name if client else "",
        "location": p.location or "", "car_number": p.car_number or "", "registration": p.registration or "",
        "ccir_number": p.ccir_number or "", "itr_number": p.itr_number or "", "registry_office": p.registry_office or "",
        "legal_reserve_ha": p.legal_reserve_ha, "app_ha": p.app_ha,
        "activities": p.activities or "", "activities_label": activities_label(p.activities),
        "total_area_ha": p.declared_area_ha or p.area_ha,
        "notes": p.notes or "", "access_route": p.access_route or "", "parcels": p.parcels or [], **registry_fields(p), "area_ha": p.area_ha, "area_label": fmt_ha(p.area_ha, 4), "has_geometry": bool(p.geometry),
        "geometry_source": p.geometry_source or "", "reports": (reports or {}).get(p.id, 0),
        "analysis": (analyses or {}).get(p.id),  # última análise guardada: data e se ainda vale
    }


def counts(db: Session, org_id: int | None) -> dict:
    props_by_client = dict(_org_filter(db.query(AreaProperty.client_id, func.count(AreaProperty.id)), AreaProperty, org_id)
                           .filter(AreaProperty.client_id.isnot(None)).group_by(AreaProperty.client_id).all())
    rep_q = _org_filter(db.query(AreaSavedReport.client_id, func.count(AreaSavedReport.id)), AreaSavedReport, org_id)
    reports_by_client = dict(rep_q.filter(AreaSavedReport.client_id.isnot(None)).group_by(AreaSavedReport.client_id).all())
    rep_p = _org_filter(db.query(AreaSavedReport.property_id, func.count(AreaSavedReport.id)), AreaSavedReport, org_id)
    reports_by_prop = dict(rep_p.filter(AreaSavedReport.property_id.isnot(None)).group_by(AreaSavedReport.property_id).all())
    return {"properties": props_by_client, "reports": reports_by_client, "reports_by_property": reports_by_prop}


def overview(db: Session, org_id: int | None) -> dict:
    clients = list_clients(db, org_id)
    by_id = {c.id: c for c in clients}
    cnt = counts(db, org_id)
    from app.services import area_client_files, area_glebas, sisgeo_saved

    analyses = sisgeo_saved.dates(db, org_id)
    glebas = area_glebas.counts(db, org_id)
    from app.services import area_cessions

    uses = area_cessions.by_property(db, org_id, by_id)
    props = [{**property_dict(p, by_id, cnt["reports_by_property"], analyses), "glebas": glebas.get(p.id, 0), **uses.get(p.id, {})} for p in list_properties(db, org_id)]
    files = area_client_files.by_client(db, list(by_id))
    return {"clients": [{**client_dict(c, cnt), "files": files.get(c.id, [])} for c in clients], "properties": props}


# --------------------------------------------------------------------------- laudos salvos

def list_saved_reports(db: Session, org_id: int | None) -> list[AreaSavedReport]:
    return _org_filter(db.query(AreaSavedReport), AreaSavedReport, org_id).order_by(AreaSavedReport.created_at.desc(), AreaSavedReport.id.desc()).all()


def get_saved_report(db: Session, org_id: int | None, report_id: Any) -> AreaSavedReport | None:
    try:
        rid = int(report_id)
    except (TypeError, ValueError):
        return None
    return _org_filter(db.query(AreaSavedReport), AreaSavedReport, org_id).filter(AreaSavedReport.id == rid).first()


def saved_report_dict(r: AreaSavedReport, props: dict[int, AreaProperty] | None = None, clients: dict[int, AreaClient] | None = None) -> dict:
    prop = (props or {}).get(r.property_id) if r.property_id else None
    client = (clients or {}).get(r.client_id) if r.client_id else None
    return {
        "id": r.id, "number": r.number, "property_id": r.property_id if prop else None, "client_id": r.client_id if client else None,
        "property_name": prop.name if prop else format_name(r.property_name), "client_name": client.name if client else r.client_name,
        "location": r.location or "", "car_number": r.car_number or "", "area_ha": r.area_ha, "area_label": fmt_ha(r.area_ha),
        "purpose": r.purpose or "", "created_at": r.created_at.strftime("%d/%m/%Y") if r.created_at else "",
        "created_iso": r.created_at.isoformat() if r.created_at else "", "file_name": r.file_name, "has_geometry": bool(r.geometry),
        "kind": "avaliacao" if (r.file_name or "").startswith("laudo_avaliacao") else "uso",
    }


def is_used_by(p: dict, client_id: int) -> bool:
    """O imóvel é do cliente, em condomínio com ele, ou está cedido a ele por contrato em vigor."""
    return p.get("client_id") == client_id or client_id in (p.get("owner_ids") or []) or client_id in (p.get("lessee_ids") or [])


def client_overview(db: Session, org_id: int | None, client_id: Any) -> dict:
    """Só os imóveis (e os laudos) de um cliente. A lista de clientes vai inteira: a edição do imóvel permite trocar o dono."""
    data = reports_overview(db, org_id)
    owner = next((c for c in data["clients"] if c["id"] == client_id), None)
    if owner is None:
        raise AreaRecordError("Esse cliente não está mais cadastrado.")
    data["properties"] = [p for p in data["properties"] if is_used_by(p, client_id)]
    data["reports"] = [r for r in data["reports"] if r["client_id"] == client_id]
    data["owner"] = {"id": owner["id"], "name": owner["name"]}
    return data


def reports_overview(db: Session, org_id: int | None) -> dict:
    from app.services import area_livestock, caf_lookup, cnd_federal_lookup, ibama_cne_lookup, sisgeo_credits

    data = overview(db, org_id)
    livestock = area_livestock.counts(db, org_id)
    props = {p.id: p for p in list_properties(db, org_id)}
    clients = {c.id: c for c in list_clients(db, org_id)}
    data["reports"] = [saved_report_dict(r, props, clients) for r in list_saved_reports(db, org_id)]
    client_docs = [c.get("document") or "" for c in data.get("clients") or []]
    caf_map = caf_lookup.get_cached_caf_map(db, _org(org_id), client_docs)
    cne_map = ibama_cne_lookup.get_cached_cne_map(db, _org(org_id), client_docs)
    cnd_map = cnd_federal_lookup.get_cached_cnd_map(db, _org(org_id), client_docs)
    for item in data.get("clients") or []:
        doc = digits(item.get("document"))
        item["livestock"] = livestock.get(item["id"])
        if len(doc) == 11 and doc in caf_map:
            item["caf"] = caf_map[doc]
        if len(doc) == 11 and doc in cnd_map:
            item["cnd_cpf"] = cnd_map[doc]
        if len(doc) in (11, 14) and doc in cne_map:
            item["ibama_cne"] = cne_map[doc]
    props_list = data.get("properties") or []
    docs_map = get_property_docs_map(db, _org(org_id), [p["id"] for p in props_list])
    from app.services import ccir_lookup

    ccir_map = ccir_lookup.emissions_map(db, _org(org_id), [p["id"] for p in props_list])
    for prop_item in props_list:
        p_docs = docs_map.get(prop_item["id"], {})
        if p_docs.get("ccir"):
            prop_item["ccir_doc"] = p_docs["ccir"]
        if prop_item["id"] in ccir_map:
            prop_item["ccir_emissao"] = ccir_map[prop_item["id"]]
        if p_docs.get("cnd_itr"):
            prop_item["cnd_itr_doc"] = p_docs["cnd_itr"]
    data["caf_configured"] = caf_lookup.is_configured()
    data["caf_cost"] = caf_lookup.credit_cost()
    data["ccir_configured"] = ccir_lookup.is_configured()
    from app.services import itr_lookup

    data["itr_configured"] = itr_lookup.is_configured()
    data["itr_cost"] = itr_lookup.credit_cost()
    data["ccir_cost"] = ccir_lookup.credit_cost()
    data["ibama_cne_configured"] = ibama_cne_lookup.is_cne_configured()
    data["ibama_cne_cost"] = ibama_cne_lookup.cne_credit_cost()
    data["cnd_cpf_configured"] = cnd_federal_lookup.is_cnd_configured()
    data["cnd_cpf_cost"] = cnd_federal_lookup.cnd_credit_cost()
    data["ibama_portal_url"] = ibama_cne_lookup.IBAMA_CNE_PORTAL_URL
    data["incra_ccir_portal_url"] = INCRA_CCIR_PORTAL_URL
    data["rfb_cnd_itr_portal_url"] = RFB_CND_ITR_PORTAL_URL
    data["rfb_cnd_cpf_portal_url"] = cnd_federal_lookup.RFB_CND_CPF_PORTAL_URL
    data["mda_caf_portal_url"] = caf_lookup.MDA_CAF_PORTAL_URL
    data["credits_balance"] = sisgeo_credits.get_balance(db, _org(org_id))
    return data


# O que a janela do laudo pode preencher quando a fazenda ainda não está em Imóveis.
_REPORT_FIELDS = ("car_number", "registration", *_TEXT_FIELDS, "legal_reserve_ha", "app_ha")


def store_report(db: Session, org_id: int | None, *, report_id: int | None, number: str, summary: dict, form: dict, perimeter: dict,
                 pdf: bytes, file_name: str, user_email: str) -> AreaSavedReport:
    """Guarda o laudo emitido. Liga ao imóvel/cliente escolhidos ou cadastra o imóvel novo quando pedido."""
    prop = get_property(db, org_id, form.get("imovel_id")) if form.get("imovel_id") else None
    client = get_client(db, org_id, form.get("cliente_id")) if form.get("cliente_id") else None
    if prop is None and form.get("cadastrar_imovel"):
        prop = save_property(db, org_id, {
            "name": summary.get("imovel") or form.get("imovel"), "client_id": client.id if client else None,
            "location": (perimeter or {}).get("location") or "", "car_number": (perimeter or {}).get("car_number") or "",
            **{k: v for k, v in (form["dados_imovel"] if isinstance(form.get("dados_imovel"), dict) else {}).items() if k in _REPORT_FIELDS and v not in (None, "")},
        }, user_email)
        if perimeter and perimeter.get("geometry"):
            set_perimeter(prop, perimeter)
            db.flush()
            _link_analysis(db, org_id, prop)
    if prop is not None and client is None and prop.client_id:
        client = db.get(AreaClient, prop.client_id)
    if prop is not None and not prop.geometry and perimeter and perimeter.get("geometry"):
        set_perimeter(prop, perimeter)
        db.flush()
        _link_analysis(db, org_id, prop)
    saved = AreaSavedReport(
        organization_id=_org(org_id), report_id=report_id, property_id=prop.id if prop else None, client_id=client.id if client else None,
        number=number, property_name=format_name(summary.get("imovel") or (prop.name if prop else "")),
        client_name=_clean(client.name if client else (summary.get("proprietario") or ""), 160),
        location=_clean((perimeter or {}).get("location") or (prop.location if prop else ""), 160),
        car_number=_clean((perimeter or {}).get("car_number") or (prop.car_number if prop else ""), 80),
        area_ha=summary.get("area_ha"), purpose=_clean(summary.get("finalidade"), 80),
        geometry=(perimeter or {}).get("geometry"), file_name=file_name[:200], pdf=pdf, created_by=user_email,
    )
    db.add(saved)
    db.flush()
    return saved


def delete_saved_report(db: Session, org_id: int | None, report_id: Any) -> None:
    r = get_saved_report(db, org_id, report_id)
    if r is None:
        raise AreaRecordError("Não achei esse laudo. Atualize a página.")
    db.delete(r)


# --------------------------------------------------------------------------- documentos do imóvel (CCIR PDF)

def _property_doc_dict(d: AreaPropertyDocument) -> dict[str, Any]:
    return {
        "doc_kind": d.doc_kind,
        "file_name": d.file_name,
        "size_bytes": int(d.size_bytes or 0),
        "doc_number": d.doc_number or "",
        "year_ref": d.year_ref or "",
        "uploaded_at": d.uploaded_at.strftime("%d/%m/%Y %H:%M") if d.uploaded_at else "",
    }


def get_property_docs_map(db: Session, org_id: int | None, property_ids: list[int]) -> dict[int, dict[str, dict[str, Any]]]:
    if not property_ids:
        return {}
    rows = _org_filter(db.query(AreaPropertyDocument), AreaPropertyDocument, _org(org_id)).filter(
        AreaPropertyDocument.property_id.in_(property_ids)
    ).all()
    out: dict[int, dict[str, dict[str, Any]]] = {}
    for row in rows:
        out.setdefault(row.property_id, {})[row.doc_kind] = _property_doc_dict(row)
    return out


def save_property_ccir_pdf(
    db: Session,
    org_id: int | None,
    property_id: Any,
    *,
    pdf_bytes: bytes,
    filename: str = "",
    user_email: str = "",
) -> dict[str, Any]:
    """Anexa (ou substitui) o PDF oficial do CCIR no imóvel rural (custo R$ 0,00 / 0 créditos)."""
    prop = get_property(db, org_id, property_id)
    if prop is None:
        raise AreaRecordError("Imóvel não encontrado.")
    if not pdf_bytes:
        raise AreaRecordError("Selecione o arquivo PDF do CCIR emitido no portal do INCRA.")
    if len(pdf_bytes) > MAX_PROPERTY_DOC_PDF_BYTES:
        raise AreaRecordError("O PDF do CCIR ultrapassa o limite de 10 MB.")
    if not pdf_bytes.lstrip().startswith(b"%PDF"):
        raise AreaRecordError("Arquivo inválido. Envie o PDF oficial do CCIR baixado do portal do INCRA.")

    read = read_document(pdf_bytes, "ccir")
    year_ref = read.year[:20]
    final_num = digits(read.number or prop.ccir_number)[:80]  # o código escrito no próprio PDF, só com os números
    slug = re.sub(r"[^A-Za-z0-9_-]+", "", final_num or prop.name)[:40] or f"imovel_{prop.id}"
    clean_name = f"ccir_{slug}.pdf"[:160]
    from app.services.area_property_docs import record_version  # a versão anterior vai para o histórico

    record_version(db, _org(org_id), prop.id, "ccir", pdf=pdf_bytes, file_name=clean_name, by=user_email, fields={k: v for k, v in {"number": final_num, "year": year_ref}.items() if v}, read=bool(read))

    # o imóvel já foi conferido por conta e usuário; o documento não guarda dono próprio, só a conta
    row = _org_filter(db.query(AreaPropertyDocument), AreaPropertyDocument, _org(org_id)).filter(
        AreaPropertyDocument.property_id == prop.id,
        AreaPropertyDocument.doc_kind == "ccir",
    ).first()
    if row is None:
        row = AreaPropertyDocument(
            organization_id=_org(org_id),
            property_id=prop.id,
            doc_kind="ccir",
            file_name=clean_name,
            content_type="application/pdf",
            size_bytes=len(pdf_bytes),
            doc_number=final_num,
            year_ref=year_ref,
            pdf_bytes=pdf_bytes,
            uploaded_by=(user_email or "")[:255],
        )
        db.add(row)
    else:
        row.file_name = clean_name
        row.content_type = "application/pdf"
        row.size_bytes = len(pdf_bytes)
        row.doc_number = final_num
        row.year_ref = year_ref
        row.pdf_bytes = pdf_bytes
        row.uploaded_by = (user_email or "")[:255]
    db.commit()
    db.refresh(row)
    return _property_doc_dict(row)


def get_property_ccir_pdf(db: Session, org_id: int | None, property_id: Any) -> tuple[bytes, str, str] | None:
    prop = get_property(db, org_id, property_id)
    if prop is None:
        return None
    row = (
        _org_filter(db.query(AreaPropertyDocument), AreaPropertyDocument, _org(org_id))
        .options(undefer(AreaPropertyDocument.pdf_bytes))
        .filter(AreaPropertyDocument.property_id == prop.id, AreaPropertyDocument.doc_kind == "ccir")
        .first()
    )
    if row is None or not row.pdf_bytes:
        return None
    return row.pdf_bytes, row.content_type or "application/pdf", row.file_name or "ccir.pdf"


def save_property_cnd_itr_pdf(
    db: Session,
    org_id: int | None,
    property_id: Any,
    *,
    pdf_bytes: bytes,
    filename: str = "",
    user_email: str = "",
) -> dict[str, Any]:
    """Anexa (ou substitui) o PDF oficial da CND do ITR (Receita Federal) no imóvel rural (0 créditos)."""
    prop = get_property(db, org_id, property_id)
    if prop is None:
        raise AreaRecordError("Imóvel não encontrado.")
    if not pdf_bytes:
        raise AreaRecordError("Selecione o arquivo PDF da certidão do ITR emitida na Receita Federal.")
    if len(pdf_bytes) > MAX_PROPERTY_DOC_PDF_BYTES:
        raise AreaRecordError("O PDF da certidão do ITR ultrapassa o limite de 10 MB.")
    if not pdf_bytes.lstrip().startswith(b"%PDF"):
        raise AreaRecordError("Arquivo inválido. Envie o PDF original da certidão do ITR, baixado na Receita Federal.")

    read = read_document(pdf_bytes, "cnd_itr")
    valid_until = read.valid_until.strftime("%d/%m/%Y") if read.valid_until else ""
    final_num = read.number[:80]  # código de controle da certidão
    slug = re.sub(r"[^A-Za-z0-9_-]+", "", re.sub(r"[^A-Za-z0-9]+", "", prop.itr_number or "") or prop.name)[:40] or f"imovel_{prop.id}"
    clean_name = f"cnd_itr_{slug}.pdf"[:160]
    from app.services.area_property_docs import record_version  # a versão anterior vai para o histórico

    record_version(db, _org(org_id), prop.id, "cnd_itr", pdf=pdf_bytes, file_name=clean_name, by=user_email, fields={k: v for k, v in {"number": final_num, "valid_until": read.valid_until.isoformat() if read.valid_until else ""}.items() if v}, read=bool(read))

    row = _org_filter(db.query(AreaPropertyDocument), AreaPropertyDocument, _org(org_id)).filter(
        AreaPropertyDocument.property_id == prop.id,
        AreaPropertyDocument.doc_kind == "cnd_itr",
    ).first()
    if row is None:
        row = AreaPropertyDocument(
            organization_id=_org(org_id),
            property_id=prop.id,
            doc_kind="cnd_itr",
            file_name=clean_name,
            content_type="application/pdf",
            size_bytes=len(pdf_bytes),
            doc_number=final_num,
            year_ref=valid_until,
            pdf_bytes=pdf_bytes,
            uploaded_by=(user_email or "")[:255],
        )
        db.add(row)
    else:
        row.file_name = clean_name
        row.content_type = "application/pdf"
        row.size_bytes = len(pdf_bytes)
        row.doc_number = final_num
        row.year_ref = valid_until
        row.pdf_bytes = pdf_bytes
        row.uploaded_by = (user_email or "")[:255]
    db.commit()
    db.refresh(row)
    return _property_doc_dict(row)


def get_property_cnd_itr_pdf(db: Session, org_id: int | None, property_id: Any) -> tuple[bytes, str, str] | None:
    prop = get_property(db, org_id, property_id)
    if prop is None:
        return None
    row = (
        _org_filter(db.query(AreaPropertyDocument), AreaPropertyDocument, _org(org_id))
        .options(undefer(AreaPropertyDocument.pdf_bytes))
        .filter(AreaPropertyDocument.property_id == prop.id, AreaPropertyDocument.doc_kind == "cnd_itr")
        .first()
    )
    if row is None or not row.pdf_bytes:
        return None
    return row.pdf_bytes, row.content_type or "application/pdf", row.file_name or "cnd_itr.pdf"


# --------------------------------------------------------------------------- menu do cliente

def client_menu(db: Session, org_id: int | None, client_id: Any, props: list[dict] | None = None) -> dict | None:
    """Faixa "Menu do cliente" no alto das páginas dele: nome, documento, contato e quantos imóveis, laudos e animais tem.
    `props` (os imóveis que ele usa) vem pronto quando a página já carregou; senão é contado aqui."""
    client = get_client(db, org_id, client_id)
    if client is None:
        return None
    from app.services import area_livestock

    if props is None:
        props = [p for p in overview(db, org_id)["properties"] if is_used_by(p, client.id)]
    reports = _org_filter(db.query(func.count(AreaSavedReport.id)), AreaSavedReport, org_id).filter(AreaSavedReport.client_id == client.id).scalar() or 0
    animals = (area_livestock.counts(db, org_id).get(client.id) or {}).get("animals", 0)
    words = [w for w in client.name.split() if len(w) > 2] or [client.name or "?"]
    return {
        "id": client.id, "name": client.name, "document_label": fmt_document(client.document),
        "document_kind": "CNPJ" if len(digits(client.document)) == 14 else "CPF",
        "phone": client.phone or "", "phone_digits": digits(client.phone), "email": client.email or "",
        "initials": "".join(w[0] for w in words[:2]).upper(),
        "properties": len(props), "reports": int(reports), "animals": int(animals),
        "first_property": props[0]["id"] if props else None,
        "cadastro": _client_registration_rows(client),
        "cliente": client_dict(client),  # o formulário "Editar cadastro" abre na própria página
    }


_ID_DOC_NAMES = {"cnh": "CNH", "rg": "RG", "cin": "CIN", "passaporte": "Passaporte"}


def _client_registration_rows(c: AreaClient) -> list[tuple[str, str]]:
    """Dados de cadastro do resumo do cliente, cada um com botão de copiar (só os preenchidos)."""
    doc = _ID_DOC_NAMES.get(c.id_doc_type or "")
    rows = [
        ("Nascimento", fmt_birth_date(c.birth_date)),
        (doc or "Documento", (c.id_doc_number or "") if doc else ""),
        ("Validade", fmt_birth_date(c.id_doc_expiry) if doc else ""),
        ("Identidade", (c.id_doc_rg or "") if doc else ""),
        ("Órgão emissor", "/".join(filter(None, [c.id_doc_issuer, c.id_doc_issuer_state])) if doc else ""),
        ("Estado civil", c.marital_status or ""),
        ("Cônjuge", c.spouse_name or ""),
        ("Endereço", address_label(c)),
    ]
    return [(label, value) for label, value in rows if value]


def analysis_summary(db: Session, scope: Any, property_id: Any) -> dict:
    """Análises no mapa (Menu do cliente): o uso do solo guardado do imóvel, com a imagem para pôr sobre o mapa. É estimativa."""
    from app.services import sisgeo_saved

    prop = get_property(db, scope, property_id)
    if prop is None:
        raise AreaRecordError("Imóvel não encontrado. Atualize a página.")
    if not prop.geometry:
        return {"tem": False, "perimetro": False}
    saved = sisgeo_saved.load(db, scope, prop.geometry)
    uso = (saved.get("partes") or {}).get("uso") or {}
    classes = [{"key": str(c.get("key") or "")[:40], "name": str(c.get("name") or "Uso do solo")[:80], "color": str(c.get("color") or "#8A958D")[:9],
                "area": round(float(c.get("hectares") or 0), 4)} for c in uso.get("classes") or [] if c.get("key") and float(c.get("hectares") or 0) > 0]
    if not classes:
        return {"tem": False, "perimetro": True, "data": saved.get("data") or "", "vencida": bool(saved.get("vencida"))}
    classes.sort(key=lambda c: -c["area"])
    overlays = [{"key": o.get("key"), "image": o.get("image")} for o in uso.get("overlays") or [] if o.get("image") and not str(o.get("key") or "").startswith("prodes")]
    return {"tem": True, "perimetro": True, "data": saved.get("data") or "", "vencida": bool(saved.get("vencida")), "source": str(uso.get("source") or "")[:80],
            "classes": classes, "area": round(sum(c["area"] for c in classes), 4), "overlays": overlays[:1], "bounds": uso.get("overlay_bounds")}
