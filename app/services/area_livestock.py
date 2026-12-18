"""Relação de semoventes do cliente (SiSGeo): regras usadas pelas rotas. O que sai no papel está em area_livestock_pdf.py."""

from __future__ import annotations

import io
import json
import re
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func
from sqlalchemy.orm import Session, undefer

from app.models.area_livestock import AreaLivestockBrandLink, AreaLivestockDeclaration, AreaLivestockDocument, AreaLivestockGroup, AreaLivestockSheet
from app.models.area_record import AreaClient, AreaProperty
from app.services.area_cessions import usable_property_ids
from app.services.area_records import AreaRecordError, _clean, _org, _org_filter, digits, fmt_document, get_client, list_properties
from app.services.property_names import format_name, name_key

MODELS = (AreaLivestockSheet, AreaLivestockGroup, AreaLivestockDeclaration, AreaLivestockDocument, AreaLivestockBrandLink)
MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_GROUPS = 200
CENT = Decimal("0.01")

# Categorias por espécie, separadas em fêmeas e machos. O que a pessoa escrever fora da lista também vale.
SPECIES = {
    "Bovino": (["Matrizes", "Novilhas", "Garrotas", "Bezerras"], ["Touros", "Bois", "Novilhos", "Garrotes", "Bezerros"],
               ["Nelore", "Anelorado", "Angus", "Brahman", "Gir", "Girolando", "Guzerá", "Holandês", "Senepol", "Sem raça definida"]),
    "Bubalino": (["Búfalas", "Novilhas", "Bezerras"], ["Búfalos", "Novilhos", "Bezerros"], ["Murrah", "Mediterrâneo", "Jafarabadi", "Carabao", "Sem raça definida"]),
    "Equino": (["Éguas", "Potras"], ["Cavalos", "Garanhões", "Potros"], ["Mangalarga Marchador", "Quarto de Milha", "Campolina", "Crioulo", "Sem raça definida"]),
    "Muar": (["Mulas"], ["Burros"], ["Sem raça definida"]),
    "Ovino": (["Ovelhas", "Borregas", "Cordeiras"], ["Carneiros", "Borregos", "Cordeiros"], ["Santa Inês", "Dorper", "Morada Nova", "Somalis", "Sem raça definida"]),
    "Caprino": (["Cabras", "Cabritas"], ["Bodes", "Cabritos"], ["Boer", "Anglo-nubiana", "Saanen", "Moxotó", "Sem raça definida"]),
    "Suíno": (["Matrizes", "Marrãs"], ["Cachaços"], ["Landrace", "Large White", "Duroc", "Pietrain", "Sem raça definida"]),
}
EXTRA_CATEGORIES = {"Suíno": ["Leitões", "Cevados"]}  # sem sexo definido pelo nome
BLOODS = ["Puro de origem", "Puro por cruza", "3/4 sangue", "1/2 sangue", "Mestiço"]
COLORS = ["Branca", "Vermelha", "Preta", "Amarela", "Cinza", "Malhada", "Variada"]
PURPOSES = ["Cria", "Recria", "Engorda", "Leite", "Reprodução", "Trabalho"]
LIENS = {"nao": "Não", "interno": "Interno", "externo": "Externo"}
PLACES = ("cara", "pescoco", "paleta", "costela", "quarto", "perna")  # pontos do desenho do Nelore, da frente para trás
PLACE_NAMES = {"cara": "cara", "pescoco": "pescoço", "paleta": "paleta", "costela": "costela", "quarto": "quarto", "perna": "perna"}
SIDES = ("direita", "esquerda")


def today() -> datetime:
    return datetime.now(ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)


def brl(value: Any) -> str:
    return f"{Decimal(value or 0):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def options() -> dict:
    return {
        "species": {k: {"categories": f + m + EXTRA_CATEGORIES.get(k, []), "breeds": breeds} for k, (f, m, breeds) in SPECIES.items()},
        "bloods": BLOODS, "colors": COLORS, "purposes": PURPOSES,
    }


def _sex(species: str, category: str) -> str:
    key = name_key(category)
    females, males, _ = SPECIES.get(species, ([], [], []))
    if key in {name_key(c) for c in females}:
        return "f"
    return "m" if key in {name_key(c) for c in males} else ""


def _client(db: Session, scope: Any, client_id: Any) -> AreaClient:
    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    return client


def _rows(db: Session, scope: Any, model, client: AreaClient):
    return _org_filter(db.query(model), model, _org(scope)).filter(model.client_id == client.id)


def _sheet(db: Session, scope: Any, client: AreaClient, user_email: str) -> AreaLivestockSheet:
    sheet = _rows(db, scope, AreaLivestockSheet, client).first()
    if sheet is None:
        sheet = AreaLivestockSheet(organization_id=_org(scope), client_id=client.id, brand_version=0, created_by=user_email)
        db.add(sheet)
    return sheet


# --------------------------------------------------------------------------- leitura do que a pessoa digitou

def parse_payload(text: Any) -> Any:
    try:
        return json.loads(text or "{}")
    except (TypeError, ValueError) as exc:
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.") from exc


def _money(value: Any) -> Decimal:
    raw = str(value or "").replace("R$", "").strip()
    if "," in raw:
        raw = raw.replace(".", "").replace(",", ".")
    try:
        number = Decimal(raw).quantize(CENT, ROUND_HALF_UP)
    except InvalidOperation as exc:
        raise AreaRecordError("Confira o valor por animal.") from exc
    if not number.is_finite() or not 0 < number <= 10_000_000:
        raise AreaRecordError("Confira o valor por animal.")
    return number


def _whole(value: Any, low: int, high: int, message: str) -> int:
    raw = str(value if value is not None else "").strip()
    if not re.fullmatch(r"[0-9]{1,9}", raw) or not low <= int(raw) <= high:
        raise AreaRecordError(message)
    return int(raw)


def _choice(value: Any, known: list[str]) -> str:
    """Usa a grafia da lista quando a pessoa digitou a mesma coisa de outro jeito ("nelore" vira "Nelore")."""
    text = _clean(value, 40)
    match = next((k for k in known if name_key(k) == name_key(text)), None) if text else None
    return match or (text[:1].upper() + text[1:])


def _place(db: Session, scope: Any, client: AreaClient, data: dict) -> tuple[int | None, str]:
    """Imóvel do cliente escolhido na lista ou, se não estiver cadastrado, o nome que a pessoa escreveu."""
    name = format_name(_clean(data.get("place"), 160))
    if len(name) < 2:
        raise AreaRecordError("Informe o imóvel onde os animais estão.")
    usable = usable_property_ids(db, scope, client.id)
    prop = next((p for p in list_properties(db, scope) if p.id in usable and name_key(p.name) == name_key(name)), None)
    return (prop.id, prop.name) if prop else (None, name)


# --------------------------------------------------------------------------- grupos de animais

def save_group(db: Session, scope: Any, client_id: Any, data: dict, user_email: str = "") -> AreaLivestockGroup:
    client = _client(db, scope, client_id)
    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.")
    rows = _rows(db, scope, AreaLivestockGroup, client)
    group = None
    if data.get("id"):
        group = rows.filter(AreaLivestockGroup.id == _whole(data["id"], 1, 10**9, "Não achei esse grupo. Atualize a página.")).first()
        if group is None:
            raise AreaRecordError("Não achei esse grupo. Atualize a página.")
    elif rows.count() >= MAX_GROUPS:
        raise AreaRecordError(f"A relação aceita até {MAX_GROUPS} grupos. Junte os animais iguais.")

    property_id, place = _place(db, scope, client, data)
    species = _choice(data.get("species"), list(SPECIES))
    if not species:
        raise AreaRecordError("Informe a espécie.")
    females, males, breeds = SPECIES.get(species, ([], [], []))
    category = _choice(data.get("category"), females + males + EXTRA_CATEGORIES.get(species, []))
    if not category:
        raise AreaRecordError("Informe a categoria dos animais.")
    share = 100 if data.get("all_mine", True) else _whole(data.get("share"), 1, 99, "A parte do produtor vai de 1 a 99%.")
    partner_document = digits(data.get("partner_document")) if share < 100 else ""
    if partner_document and len(partner_document) not in (11, 14):
        raise AreaRecordError("O CPF do outro dono tem 11 números e o CNPJ tem 14. Confira ou deixe em branco.")
    lien = str(data.get("lien") or "nao")
    if lien not in LIENS:
        raise AreaRecordError("Informe se os animais estão presos a alguma dívida.")
    age = str(data.get("age_months") if data.get("age_months") is not None else "").strip()
    values = {
        "property_id": property_id, "place": place, "species": species, "category": category,
        "quantity": _whole(data.get("quantity"), 1, 1_000_000, "Confira a quantidade de animais."),
        "breed": _choice(data.get("breed"), breeds), "blood": _choice(data.get("blood"), BLOODS),
        "color": _choice(data.get("color"), COLORS), "purpose": _choice(data.get("purpose"), PURPOSES),
        "age_months": _whole(age, 0, 600, "Confira a idade. Ela é em meses.") if age else None,
        "unit_value": _money(data.get("unit_value")), "share": share,
        "partner_name": _clean(data.get("partner_name"), 160) if share < 100 else "", "partner_document": partner_document,
        "pledgeable": bool(data.get("pledgeable", True)), "lien": lien,
        "lien_holder": _clean(data.get("lien_holder"), 120) if lien != "nao" else "",
        "lien_contract": _clean(data.get("lien_contract"), 60) if lien != "nao" else "",
    }
    if group is None:
        group = AreaLivestockGroup(organization_id=_org(scope), client_id=client.id, created_by=user_email)
        db.add(group)
    for key, value in values.items():
        setattr(group, key, value)
    db.flush()
    return group


def delete_group(db: Session, scope: Any, client_id: Any, group_id: int) -> None:
    group = _rows(db, scope, AreaLivestockGroup, _client(db, scope, client_id)).filter(AreaLivestockGroup.id == group_id).first()
    if group is None:
        raise AreaRecordError("Não achei esse grupo. Atualize a página.")
    db.delete(group)
    db.flush()


_SNAPSHOT = ("property_id", "place", "species", "category", "quantity", "breed", "blood", "color", "purpose", "age_months",
             "share", "partner_name", "partner_document", "pledgeable", "lien", "lien_holder", "lien_contract")


def copy_last(db: Session, scope: Any, client_id: Any, user_email: str = "") -> None:
    """Traz os grupos do último PDF emitido para uma relação vazia."""
    client = _client(db, scope, client_id)
    if _rows(db, scope, AreaLivestockGroup, client).count():
        raise AreaRecordError("Esta relação já tem animais.")
    last = _rows(db, scope, AreaLivestockDocument, client).order_by(AreaLivestockDocument.id.desc()).first()
    if last is None:
        raise AreaRecordError("Ainda não há relação emitida para copiar.")
    mine = usable_property_ids(db, scope, client.id)
    for item in last.groups:
        group = AreaLivestockGroup(organization_id=_org(scope), client_id=client.id, created_by=user_email,
                                   unit_value=Decimal(item["unit_value"]), **{key: item[key] for key in _SNAPSHOT})
        if group.property_id not in mine:
            group.property_id = None
        db.add(group)
    db.flush()


# --------------------------------------------------------------------------- marca a ferro

def _brand_png(raw: bytes, digital: bool = False, turns: int = 0) -> bytes:
    """Imagem da marca em PNG: a própria foto ou, com `digital`, só o traço passado a limpo e recortado."""
    from PIL import Image, ImageOps

    from app.services import brand_drawing

    if len(raw) > MAX_FILE_BYTES:
        raise AreaRecordError("A imagem da marca passa de 10 MB. Envie uma menor.")
    try:
        image = Image.open(io.BytesIO(raw))
        if image.format not in ("PNG", "JPEG", "WEBP") or image.width * image.height > 60_000_000:
            raise ValueError("formato")
        image.load()
        if digital:
            picture = brand_drawing.digitize(image, turns)
        else:
            image = ImageOps.exif_transpose(image).convert("RGBA")
            image.thumbnail((640, 640))
            image = image.rotate(-90 * (turns % 4), expand=True)
            picture = Image.new("RGB", image.size, "white")
            picture.paste(image, mask=image.getchannel("A"))
    except Exception as exc:
        raise AreaRecordError("Não consegui abrir essa imagem. Envie uma foto em JPG ou PNG.") from exc
    if picture is None:
        raise AreaRecordError("Não consegui separar o desenho do fundo. Tire a foto de perto, com boa luz, ou use a foto.")
    out = io.BytesIO()
    picture.save(out, format="PNG", optimize=True)
    return out.getvalue()


def _turns(value: Any) -> int:
    return int(value or 0) % 4 if re.fullmatch(r"[0-9]{0,2}", str(value or "")) else 0


def draw_brand(data: dict, image: bytes | None) -> bytes:
    """Desenho digital para a pessoa conferir antes de salvar. Nada é guardado."""
    if not image:
        raise AreaRecordError("Envie a foto da marca.")
    return _brand_png(image, True, _turns(data.get("turns") if isinstance(data, dict) else 0))


def save_brand(db: Session, scope: Any, client_id: Any, data: dict, image: bytes | None, user_email: str = "") -> None:
    place, side = str(data.get("place") or ""), str(data.get("side") or "")
    if place not in PLACES or side not in SIDES:
        raise AreaRecordError("Informe em que parte do animal e de que lado fica a marca.")
    from app.services import brand_links

    client = _client(db, scope, client_id)
    if data.get("link_id"):
        png = brand_links.use(db, scope, client, data["link_id"], data.get("link_version"))  # desenho que chegou pelo telefone
    else:
        png = _brand_png(image, bool(data.get("digital")), _turns(data.get("turns"))) if image else None
    sheet = _sheet(db, scope, client, user_email)
    sheet.brand_place, sheet.brand_side = place, side
    sheet.ear_mark, sheet.brand_registry = _clean(data.get("ear_mark"), 80), _clean(data.get("registry"), 60)
    fors = data.get("brand_for") if isinstance(data.get("brand_for"), list) else []
    sheet.brand_for = "|".join(dict.fromkeys(c for c in (_clean(x, 40) for x in fors[:20]) if c and "|" not in c))[:300]  # vazio = todos os animais
    if png:
        sheet.brand_image, sheet.brand_version = png, (sheet.brand_version or 0) + 1
    db.flush()


def brand_image(db: Session, scope: Any, client_id: Any) -> bytes | None:
    sheet = _rows(db, scope, AreaLivestockSheet, _client(db, scope, client_id)).options(undefer(AreaLivestockSheet.brand_image)).first()
    return sheet.brand_image if sheet else None


def brand_for(sheet: AreaLivestockSheet | None) -> list[str]:
    """Categorias que levam a marca; lista vazia = todos os animais."""
    return [c for c in ((sheet.brand_for if sheet else "") or "").split("|") if c]


def brand_text(sheet: AreaLivestockSheet | None) -> str:
    """Onde fica e, se não for em todos, em quais animais (para o documento)."""
    label, cats = brand_label(sheet), brand_for(sheet)
    return f"{label} · só em {', '.join(c.lower() for c in cats)}" if label and cats else label


def brand_label(sheet: AreaLivestockSheet | None) -> str:
    """"perna direita", "quarto esquerdo", "cara, lado direito"."""
    if sheet is None or not sheet.brand_place:
        return ""
    nome = PLACE_NAMES.get(sheet.brand_place, sheet.brand_place)
    if sheet.brand_place == "cara":
        return f"cara, lado {'direito' if sheet.brand_side == 'direita' else 'esquerdo'}"
    if sheet.brand_place in ("pescoco", "quarto"):  # masculinos: "quarto esquerdo"
        return f"{nome} {'direito' if sheet.brand_side == 'direita' else 'esquerdo'}"
    return f"{nome} {sheet.brand_side}"


# --------------------------------------------------------------------------- declaração do rebanho

def _declared_on(value: Any) -> date | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        found = datetime.strptime(raw, "%d/%m/%Y").date()
    except ValueError as exc:
        raise AreaRecordError("Confira a data da declaração. Use dia, mês e ano, como 20/09/2026.") from exc
    if found.year < 2000 or found > today().date():
        raise AreaRecordError("Confira a data da declaração.")
    return found


def _find_declaration(items: list[AreaLivestockDeclaration], property_id: int | None, place: str) -> AreaLivestockDeclaration | None:
    if property_id:
        return next((d for d in items if d.property_id == property_id), None)
    return next((d for d in items if not d.property_id and name_key(d.place) == name_key(place)), None)


def save_declarations(db: Session, scope: Any, client_id: Any, entries: Any, files: dict[int, tuple[str, bytes]], user_email: str = "") -> None:
    """`entries` traz um item por imóvel; `files` tem o PDF pela posição do item."""
    client = _client(db, scope, client_id)
    if not isinstance(entries, list):
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.")
    current = _rows(db, scope, AreaLivestockDeclaration, client).all()
    for index, entry in enumerate(entries[:MAX_GROUPS]):
        property_id, place = _place(db, scope, client, entry)
        raw = str(entry.get("animals") if entry.get("animals") is not None else "").strip()
        animals = _whole(raw, 0, 1_000_000, f"Confira os animais da declaração de {place}.") if raw else None
        declared_on = _declared_on(entry.get("date"))
        item = _find_declaration(current, property_id, place)
        name, pdf = files.get(index, ("", b""))
        if pdf and (len(pdf) > MAX_FILE_BYTES or not pdf.lstrip().startswith(b"%PDF")):
            raise AreaRecordError("O arquivo da declaração precisa ser um PDF de até 10 MB.")
        if item is None:
            if animals is None and declared_on is None and not pdf:
                continue
            item = AreaLivestockDeclaration(organization_id=_org(scope), client_id=client.id, created_by=user_email, file_name="")
            db.add(item)
            current.append(item)
        item.property_id, item.place, item.animals, item.declared_on = property_id, place, animals, declared_on
        if pdf:
            item.pdf, item.file_name, item.file_at = pdf, _file_name(name), today()
        elif entry.get("remove_file"):
            item.pdf, item.file_name, item.file_at = None, "", None
    db.flush()


def _file_name(name: str) -> str:
    stem = re.sub(r"\.pdf$", "", str(name or "").rsplit("/", 1)[-1], flags=re.I)
    return (name_key(stem).lower().replace(" ", "-")[:80] or "declaracao") + ".pdf"


def declaration_pdf(db: Session, scope: Any, client_id: Any, declaration_id: int) -> tuple[bytes, str] | None:
    item = _rows(db, scope, AreaLivestockDeclaration, _client(db, scope, client_id)).filter(AreaLivestockDeclaration.id == declaration_id).first()
    return (item.pdf, item.file_name) if item and item.pdf else None


# --------------------------------------------------------------------------- resumo e tela

def _share_value(group: AreaLivestockGroup) -> Decimal:
    return group.quantity * group.unit_value


def totals(groups: list[AreaLivestockGroup]) -> dict:
    """Livre para garantia = só a parte do produtor, penhorável e sem dívida. O resto é dívida ou fica fora (outro dono, impenhorável)."""
    total = sum((_share_value(g) for g in groups), Decimal(0))
    owed = sum((_share_value(g) for g in groups if g.lien != "nao"), Decimal(0))
    free = sum((_share_value(g) * g.share / 100 for g in groups if g.lien == "nao" and g.pledgeable), Decimal(0)).quantize(CENT, ROUND_HALF_UP)
    animals = sum(g.quantity for g in groups)
    sexes = {key: sum(g.quantity for g in groups if _sex(g.species, g.category) == key) for key in ("f", "m", "")}
    return {
        "animals": animals, "total": float(total), "owed": float(owed), "free": float(free), "outside": float(total - owed - free),
        "average": float((total / animals).quantize(CENT, ROUND_HALF_UP)) if animals else 0,
        "females": sexes["f"], "males": sexes["m"], "other_sex": sexes[""],
        "has_blocked": any(not g.pledgeable for g in groups if g.lien == "nao"),
    }


def ordered_groups(db: Session, scope: Any, client: AreaClient) -> list[AreaLivestockGroup]:
    return _rows(db, scope, AreaLivestockGroup, client).order_by(AreaLivestockGroup.id).all()


def by_place(groups: list[AreaLivestockGroup]) -> list[tuple[str, list[AreaLivestockGroup]]]:
    """Grupos separados por imóvel, na ordem em que cada imóvel entrou."""
    out: dict[Any, list[AreaLivestockGroup]] = {}
    for g in groups:
        out.setdefault(g.property_id or name_key(g.place), []).append(g)
    return [(items[0].place, items) for items in out.values()]


def _place_detail(prop: AreaProperty | None) -> str:
    """Matrícula e município do imóvel, para sair ao lado do nome no documento."""
    if prop is None:
        return ""
    number = re.sub(r"(?i)^matr[ií]cula\s*(n[º°o.]*\s*)?:?\s*", "", (prop.registration or "").strip())
    return "  ·  ".join(filter(None, [f"Matrícula {number}" if number else "", (prop.location or "").strip()]))


def _refresh_places(groups: list, props: dict[int, AreaProperty]) -> None:
    """O nome do imóvel acompanha o cadastro enquanto ele existir."""
    for item in groups:
        prop = props.get(item.property_id) if item.property_id else None
        if prop and prop.name != item.place:
            item.place = prop.name


def group_dict(g: AreaLivestockGroup) -> dict:
    return {
        "id": g.id, "place": g.place, "species": g.species, "category": g.category, "quantity": g.quantity, "breed": g.breed, "blood": g.blood,
        "color": g.color, "purpose": g.purpose, "age_months": g.age_months, "unit_value": float(g.unit_value), "total": float(_share_value(g)),
        "share": g.share, "partner_name": g.partner_name, "partner_document": fmt_document(g.partner_document), "pledgeable": g.pledgeable,
        "lien": g.lien, "lien_holder": g.lien_holder, "lien_contract": g.lien_contract,
        "missing": [label for key, label in (("breed", "raça"), ("blood", "grau de mestiçagem"), ("color", "cor"), ("purpose", "finalidade"), ("age_months", "idade"))
                    if getattr(g, key) in (None, "")],
    }


def _agency(locations: list[str]) -> str:
    """Na Bahia a declaração é da ADAB; em outro estado o nome muda."""
    from app.services.ibge_municipalities import parse_location_uf_city

    states = {uf for uf in (parse_location_uf_city(text)[0] for text in locations if text) if uf}
    return "ADAB" if not states or states == {"BA"} else "defesa animal"


def _signer(db: Session, scope: Any, sheet: AreaLivestockSheet | None) -> dict:
    """Quem assina como técnico: o padrão do cadastro da empresa. Sem cadastro, vem o último que a pessoa usou."""
    from app.services import area_company

    office = area_company.for_documents(db, scope)
    if sheet is None or not (sheet.company or sheet.technician):
        sheet = _org_filter(db.query(AreaLivestockSheet), AreaLivestockSheet, scope).filter(AreaLivestockSheet.technician != "").order_by(AreaLivestockSheet.updated_at.desc()).first() or sheet
    last = {"name": sheet.technician if sheet else "", "role": sheet.technician_role if sheet else "", "registry": sheet.technician_registry if sheet else ""}
    return {"company": office["company"] or (sheet.company if sheet else ""), **(office["technicians"] or [last])[0], "technicians": office["technicians"]}


def overview(db: Session, scope: Any, client_id: Any) -> dict:
    client = _client(db, scope, client_id)
    usable = usable_property_ids(db, scope, client.id)  # dele, em condomínio ou cedido a ele por contrato em vigor
    mine = [p for p in list_properties(db, scope) if p.id in usable]
    props = {p.id: p for p in mine}
    from app.services import brand_links

    groups = ordered_groups(db, scope, client)
    declarations = _rows(db, scope, AreaLivestockDeclaration, client).all()
    _refresh_places(groups, props)
    sheet = _rows(db, scope, AreaLivestockSheet, client).first()
    places = []
    for name, items in by_place(groups):
        prop = props.get(items[0].property_id) if items[0].property_id else None
        sums, dec = totals(items), _find_declaration(declarations, items[0].property_id, name)
        places.append({
            "name": name, "detail": " · ".join(filter(None, [prop.location, f"Matrícula {prop.registration}" if prop.registration else ""])) if prop else "",
            "groups": [group_dict(g) for g in items], "animals": sums["animals"], "total": sums["total"],
            "declaration": {
                "id": dec.id, "animals": dec.animals, "date": dec.declared_on.strftime("%d/%m/%Y") if dec.declared_on else "",
                "file_name": dec.file_name, "file_date": dec.file_at.strftime("%d/%m/%Y") if dec.file_at else "",
            } if dec else None,
        })
    documents = _rows(db, scope, AreaLivestockDocument, client).order_by(AreaLivestockDocument.id.desc()).limit(50).all()
    return {
        "client": {"id": client.id, "name": client.name, "document": fmt_document(client.document), "document_kind": "CNPJ" if len(client.document or "") == 14 else "CPF", "phone": digits(client.phone)},
        "properties": [{"id": p.id, "name": p.name, "location": p.location or "", "sisfarm": p.sisfarm_farm_id} for p in mine],
        "places": places, "totals": totals(groups), "agency": _agency([props[g.property_id].location for g in groups if g.property_id in props]),
        "brand": {
            "label": brand_label(sheet), "place": sheet.brand_place if sheet else "", "side": sheet.brand_side if sheet else "",
            "ear_mark": sheet.ear_mark if sheet else "", "registry": sheet.brand_registry if sheet else "", "for": brand_for(sheet), "version": (sheet.brand_version or 0) if sheet else 0,
            "received": brand_links.waiting(db, scope, client),
        },
        "signer": _signer(db, scope, sheet),
        "documents": [{"id": d.id, "date": d.created_at.strftime("%d/%m/%Y"), "animals": d.animals, "total": float(d.total)} for d in documents],
    }


def counts(db: Session, scope: Any) -> dict[int, dict]:
    """Por cliente: animais e imóveis da relação, para a linha da ficha."""
    rows = _org_filter(db.query(AreaLivestockGroup.client_id, AreaLivestockGroup.property_id, AreaLivestockGroup.place, func.sum(AreaLivestockGroup.quantity)),
                       AreaLivestockGroup, scope).group_by(AreaLivestockGroup.client_id, AreaLivestockGroup.property_id, AreaLivestockGroup.place).all()
    out: dict[int, dict] = {}
    for client_id, property_id, place, animals in rows:
        item = out.setdefault(client_id, {"animals": 0, "keys": set()})
        item["animals"] += int(animals or 0)
        item["keys"].add(property_id or name_key(place))
    return {key: {"animals": item["animals"], "places": len(item["keys"])} for key, item in out.items()}


def clients_overview(db: Session, scope: Any) -> dict:
    """Página Semoventes: todos os clientes, com o que cada um já tem na relação. Quem tem animais vem primeiro."""
    from app.services.area_records import list_clients

    sheets = counts(db, scope)
    values = dict(_org_filter(db.query(AreaLivestockGroup.client_id, func.sum(AreaLivestockGroup.quantity * AreaLivestockGroup.unit_value)), AreaLivestockGroup, scope)
                  .group_by(AreaLivestockGroup.client_id).all())
    issued = dict(_org_filter(db.query(AreaLivestockDocument.client_id, func.max(AreaLivestockDocument.created_at)), AreaLivestockDocument, scope)
                  .group_by(AreaLivestockDocument.client_id).all())
    rows = []
    for client in list_clients(db, scope):
        sheet = sheets.get(client.id) or {"animals": 0, "places": 0}
        when = issued.get(client.id)
        words = [word for word in (client.name or "").split() if len(word) > 2] or (client.name or "?").split() or ["?"]
        rows.append({
            "id": client.id, "name": client.name, "document": fmt_document(client.document), "animals": sheet["animals"], "places": sheet["places"],
            "value": brl(values.get(client.id)), "issued": when.strftime("%d/%m/%Y") if when else "",
            "initials": (words[0][0] + (words[-1][0] if len(words) > 1 else "")).upper(), "search": f"{name_key(client.name)} {digits(client.document)}",
        })
    rows.sort(key=lambda row: (not row["animals"], name_key(row["name"])))
    ready = [row for row in rows if row["animals"]]
    return {"clients": rows, "ready": len(ready), "pending": len(rows) - len(ready), "animals": sum(row["animals"] for row in ready),
            "value": brl(sum((Decimal(values.get(row["id"]) or 0) for row in ready), Decimal(0)))}


# --------------------------------------------------------------------------- emissão

def emit(db: Session, scope: Any, client_id: Any, data: dict, user_email: str = "") -> AreaLivestockDocument:
    from app.services import area_company, area_livestock_pdf
    from app.services import area_report_settings as ars

    client = _client(db, scope, client_id)
    if not isinstance(data, dict) or data.get("checked") is not True:
        raise AreaRecordError("Marque que o produtor conferiu os dados.")
    groups = ordered_groups(db, scope, client)
    if not groups:
        raise AreaRecordError("Adicione os animais antes de emitir.")
    props = {p.id: p for p in list_properties(db, scope)}
    _refresh_places(groups, props)
    sheet = _sheet(db, scope, client, user_email)
    sheet.company, sheet.technician = _clean(data.get("company"), 120), _clean(data.get("name"), 120)
    sheet.technician_role, sheet.technician_registry = _clean(data.get("role"), 80), _clean(data.get("registry"), 40)
    db.flush()
    pdf = area_livestock_pdf.build(
        name=client.name, document=fmt_document(client.document), document_kind="CNPJ" if len(client.document or "") == 14 else "CPF",
        places=[((name, _place_detail(props.get(items[0].property_id))), items) for name, items in by_place(groups)], brand=brand_text(sheet), brand_png=sheet.brand_image,
        signer=[sheet.company, sheet.technician, sheet.technician_role, area_company.registry_label(sheet.technician_registry)],
        head=_company_head(db, scope, area_company, ars),
    )
    sums = totals(groups)
    item = AreaLivestockDocument(
        organization_id=_org(scope), client_id=client.id, animals=sums["animals"], total=sum((_share_value(g) for g in groups), Decimal(0)),
        groups=[{**{key: getattr(g, key) for key in _SNAPSHOT}, "unit_value": str(g.unit_value)} for g in groups],
        file_name=f"relacao-de-semoventes-{name_key(client.name).lower().replace(' ', '-')[:60] or 'cliente'}.pdf", pdf=pdf, created_by=user_email, created_at=today(),
    )
    db.add(item)
    db.flush()
    return item


def _company_head(db: Session, scope: Any, area_company: Any, ars: Any) -> dict:
    """Logotipo e dados da empresa de assistência técnica (Configurações › Empresa), como nos laudos."""
    company = area_company.get(db, scope)
    if not company:
        return {}
    city = " - ".join(x for x in (getattr(company, "city", "") or "", getattr(company, "state", "") or "") if x)
    return {"name": company.name or "", "document": f"CNPJ {fmt_document(company.document)}" if getattr(company, "document", None) else "",
            "city": city, "logo": company.logo if getattr(company, "has_logo", False) else None, "contact": ars.footer_line(db, scope)}


def document_pdf(db: Session, scope: Any, client_id: Any, document_id: int) -> tuple[bytes, str] | None:
    item = _rows(db, scope, AreaLivestockDocument, _client(db, scope, client_id)).filter(AreaLivestockDocument.id == document_id).first()
    return (item.pdf, item.file_name) if item else None


# --------------------------------------------------------------------------- quando o cliente ou o imóvel sai do cadastro

def delete_for_client(db: Session, client_id: int) -> None:
    for model in MODELS:
        db.query(model).filter(model.client_id == client_id).delete(synchronize_session=False)


def unlink_property(db: Session, property_id: int) -> None:
    """O imóvel sai, mas os animais continuam na relação com o nome guardado."""
    for model in (AreaLivestockGroup, AreaLivestockDeclaration):
        db.query(model).filter(model.property_id == property_id).update({model.property_id: None}, synchronize_session=False)
