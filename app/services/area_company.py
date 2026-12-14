"""Empresa de assistência técnica do SiSGeo: cadastro, logotipo, técnicos e o que entra nos documentos."""

from __future__ import annotations

import io
import json
import math
import re
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_company import AreaCompany, AreaTechnician
from app.services import coffee_buyers
from app.services.area_records import ADDRESS_FIELDS, AreaRecordError, _clean, _org, _org_filter, _save_address, address_label, default_city, digits, fmt_document
from app.services.property_names import format_name, name_key

MODELS = (AreaCompany, AreaTechnician)
MAX_LOGO_BYTES = 5 * 1024 * 1024
MAX_TECHNICIANS = 40
_EDIT_NUMBERS = ("x", "y", "z", "g", "q", "fl", "cx", "cy", "cw", "ch")
_EDIT_SHAPES = ("livre", "deitado", "quadrado")


def get(db: Session, scope: Any) -> AreaCompany | None:
    return _org_filter(db.query(AreaCompany), AreaCompany, scope).order_by(AreaCompany.id).first()


def technicians(db: Session, scope: Any) -> list[AreaTechnician]:
    return _org_filter(db.query(AreaTechnician), AreaTechnician, scope).order_by(AreaTechnician.id).all()


# --------------------------------------------------------------------------- conferência dos campos

def _phone(value: Any) -> str:
    d = digits(value)
    if not d:
        return ""
    if len(d) not in (10, 11):
        raise AreaRecordError("Informe o DDD e o número do telefone.")
    return f"({d[:2]}) {d[2:-4]}-{d[-4:]}"


def _cpf(value: Any, whose: str) -> str:
    d = digits(value)
    if d and not coffee_buyers.valid_cpf(d):
        raise AreaRecordError(f"Confira o CPF {whose}.")
    return d


def _registry(value: Any, technician: bool) -> str:
    """O número do CREA não é conferido (cada estado usa o seu tamanho). No CFTA, o do técnico é o CPF dele."""
    text = _clean(value, 40)
    if not text:
        return ""
    if not digits(text):
        raise AreaRecordError("Falta o número do registro.")
    if technician and text.upper().startswith("CFTA") and not coffee_buyers.valid_cpf(digits(text)):
        raise AreaRecordError("No CFTA, o número é o CPF do técnico. Confira.")
    return text


def lookup(value: Any) -> dict:
    """Dados públicos do CNPJ, prontos para os campos da tela. Nada é gravado aqui."""
    cnpj = digits(value)
    if len(cnpj) != 14:
        raise AreaRecordError("O CNPJ tem 14 números. Confira se falta algum.")
    if not coffee_buyers.valid_cnpj(cnpj):
        raise AreaRecordError("Este CNPJ não existe. Confira os números.")
    found = coffee_buyers.lookup_cnpj(cnpj)
    if not found or not found["name"]:
        raise AreaRecordError("Não encontramos este CNPJ agora. Tente de novo ou preencha à mão.")
    legal = re.sub(r" Me$", " ME", format_name(found["name"], 180))
    try:
        phone = _phone(found["phone"])
    except AreaRecordError:
        phone = ""
    return {
        "document": fmt_document(cnpj), "legal_name": legal, "name": format_name(found["trade_name"], 120) or legal[:120], "phone": phone, "email": found["email"],
        "manager_name": format_name(found.get("manager")), "active": found["active"],
        "address": _accents({key: found[key] for key in ("postal_code", "street", "number", "complement", "district", "city", "state")}),
    }


def _accents(address: dict) -> dict:
    """A Receita escreve sem acento. Onde o nome é o mesmo da nossa base de endereços, vale a grafia certa dela."""
    from app.services import address_search

    try:
        item = address_search.by_cep(address["postal_code"]) if address["postal_code"] else None
    except address_search.AddressServiceDown:
        item = None
    if not item:
        return address
    known = {"street": item["street"], "city": item["city"], "district": item["ranges"][0]["district"] if item["ranges"] else ""}
    return {**address, **{key: value for key, value in known.items() if value and name_key(value) == name_key(address[key])}}


# --------------------------------------------------------------------------- logotipo

def _open_logo(raw: bytes, box: tuple[int, int]) -> bytes:
    from PIL import Image, ImageOps

    if len(raw) > MAX_LOGO_BYTES:
        raise AreaRecordError("A imagem passa de 5 MB. Escolha uma menor.")
    try:
        image = Image.open(io.BytesIO(raw))
        if image.format not in ("PNG", "JPEG") or image.width * image.height > 40_000_000:
            raise ValueError("formato")
        image = ImageOps.exif_transpose(image).convert("RGBA")
        image.thumbnail(box)
        if image.getchannel("A").getextrema()[0] == 255:
            image = image.convert("RGB")
        out = io.BytesIO()
        image.save(out, format="PNG", optimize=True)  # regravar tira os metadados do arquivo
    except Exception as exc:
        raise AreaRecordError("Não deu para abrir esta imagem. Escolha um logotipo em PNG ou JPG.") from exc
    return out.getvalue()


def _edit(value: Any) -> dict:
    try:
        data = json.loads(str(value or "{}"))
        edit = {key: round(float(data[key]), 3) for key in _EDIT_NUMBERS}
    except (KeyError, TypeError, ValueError):
        return {}
    if not all(math.isfinite(number) for number in edit.values()):
        return {}
    return {**edit, "fu": bool(data.get("fu", True)), "fo": data.get("fo") if data.get("fo") in _EDIT_SHAPES else "livre"}


def _save_logo(company: AreaCompany, data: dict, logo: bytes | None, source: bytes | None) -> None:
    if logo:
        company.logo = _open_logo(logo, (1000, 500))
        if source:
            company.logo_source = _open_logo(source, (1600, 1600))
        company.logo_edit = _edit(data.get("logo_edit"))
        company.has_logo = True
    elif data.get("logo_remove"):
        company.logo = company.logo_source = company.logo_edit = None
        company.has_logo = False
    else:
        return
    company.logo_version = (company.logo_version or 0) + 1


# --------------------------------------------------------------------------- gravação

def save(db: Session, scope: Any, data: dict, user_email: str = "", logo: bytes | None = None, source: bytes | None = None) -> AreaCompany:
    legal = _clean(data.get("legal_name"), 180)
    if len(legal) < 2:
        raise AreaRecordError("Informe a razão social da empresa.")
    cnpj = digits(data.get("document"))
    if cnpj and len(cnpj) != 14:
        raise AreaRecordError("O CNPJ tem 14 números. Confira se falta algum.")
    if cnpj and not coffee_buyers.valid_cnpj(cnpj):
        raise AreaRecordError("Este CNPJ não existe. Confira os números.")
    email = _clean(data.get("email"), 160)
    if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise AreaRecordError("Confira o e-mail da empresa.")
    values = {
        "document": cnpj, "legal_name": legal, "name": _clean(data.get("name"), 120) or legal[:120], "registry": _registry(data.get("registry"), False),
        "phone": _phone(data.get("phone")), "email": email, "manager_name": _clean(data.get("manager_name"), 160),
        "manager_document": _cpf(data.get("manager_document"), "do responsável legal"),
    }
    company = get(db, scope)
    if company is None:
        company = AreaCompany(organization_id=_org(scope), created_by=user_email, logo_version=0, has_logo=False)
    for key, value in values.items():
        setattr(company, key, value)
    _save_address(company, data)
    _save_logo(company, data, logo, source)
    db.add(company)
    db.flush()
    return company


def _technician(db: Session, scope: Any, tech_id: Any) -> AreaTechnician:
    found = next((t for t in technicians(db, scope) if str(t.id) == str(tech_id)), None)
    if found is None:
        raise AreaRecordError("Não achei esse técnico. Atualize a página e tente de novo.")
    return found


def set_default(db: Session, scope: Any, tech_id: Any) -> None:
    """Só um técnico assina por padrão."""
    chosen = _technician(db, scope, tech_id)
    for tech in technicians(db, scope):
        tech.is_default = tech.id == chosen.id
    db.flush()


def save_technician(db: Session, scope: Any, data: dict, user_email: str = "") -> AreaTechnician:
    name = _clean(data.get("name"), 120)
    if len(name) < 2:
        raise AreaRecordError("Informe o nome do técnico.")
    values = {"name": name, "role": _clean(data.get("role"), 80), "registry": _registry(data.get("registry"), True),
              "document": _cpf(data.get("document"), "do técnico"), "phone": _phone(data.get("phone"))}
    if data.get("id"):
        tech = _technician(db, scope, data["id"])
    else:
        if len(technicians(db, scope)) >= MAX_TECHNICIANS:
            raise AreaRecordError(f"O limite é de {MAX_TECHNICIANS} técnicos. Exclua quem não assina mais.")
        tech = AreaTechnician(organization_id=_org(scope), created_by=user_email, is_default=False)
    for key, value in values.items():
        setattr(tech, key, value)
    db.add(tech)
    db.flush()
    others = [t for t in technicians(db, scope) if t.id != tech.id and t.is_default]
    if data.get("is_default") or not others:  # sempre há um escolhido
        set_default(db, scope, tech.id)
    return tech


def delete_technician(db: Session, scope: Any, tech_id: Any) -> None:
    tech = _technician(db, scope, tech_id)
    was_default = tech.is_default
    db.delete(tech)
    db.flush()
    rest = technicians(db, scope)
    if was_default and rest:
        rest[0].is_default = True
        db.flush()


# --------------------------------------------------------------------------- leitura

def company_dict(c: AreaCompany) -> dict:
    return {
        "document": fmt_document(c.document), "legal_name": c.legal_name, "name": c.name, "registry": c.registry, "phone": c.phone, "email": c.email,
        "manager_name": c.manager_name, "manager_document": fmt_document(c.manager_document),
        **{key: getattr(c, key) or "" for key in ("postal_code", "state", *ADDRESS_FIELDS)}, "address_label": address_label(c),
        "logo": logo_url(c), "logo_edit": c.logo_edit or {},
    }


def logo_url(c: AreaCompany | None) -> str:
    return f"/sisgeo/empresa/logotipo?v={c.logo_version}" if c is not None and c.has_logo else ""


def technician_dict(t: AreaTechnician) -> dict:
    return {"id": t.id, "name": t.name, "role": t.role, "registry": t.registry, "document": fmt_document(t.document), "phone": t.phone, "is_default": t.is_default}


def overview(db: Session, scope: Any) -> dict:
    company = get(db, scope)
    state = (company.state if company else "") or default_city(db, scope)[1]
    return {"company": company_dict(company) if company else None, "technicians": [technician_dict(t) for t in technicians(db, scope)], "state": state}


def for_documents(db: Session, scope: Any) -> dict:
    """O que já vem preenchido nos documentos. O técnico padrão é o primeiro da lista; CPF e telefone não saem daqui."""
    company = get(db, scope)
    people = sorted(technicians(db, scope), key=lambda t: not t.is_default)
    return {"company": company.name if company else "", "logo": logo_url(company),
            "technicians": [{"name": t.name, "role": t.role, "registry": t.registry} for t in people]}


def registry_label(value: str) -> str:
    """Registro como sai no papel. Números antigos, sem o nome do conselho, são do CREA."""
    text = str(value or "").strip()
    return text if not text or re.match(r"(?i)(crea|cfta)\b", text) else f"CREA {text}"
