"""Trazer do SiSFarm para o SiSGeo: a fazenda cadastrada vira imóvel e o rebanho vira grupos da relação de semoventes.

Só lê o SiSFarm (nada muda lá). Vale para as fazendas da mesma organização de quem usa o SiSGeo.
O que vem só preenche o formulário ou a lista; quem confirma e grava é a pessoa.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_livestock import AreaLivestockGroup
from app.models.area_record import AreaProperty
from app.models.farm import Farm
from app.models.livestock import LivestockAnimal
from app.services import area_animal_values, area_livestock, livestock_herd
from app.services.area_records import AreaRecordError, _org, digits, list_properties
from app.services.property_names import format_name, name_key

# Categoria do SiSFarm (bovinos) -> categoria da relação. Bezerro muda pelo sexo.
CATEGORY = {"vaca": "Matrizes", "novilha": "Novilhas", "garrote": "Garrotes", "boi": "Bois", "touro": "Touros"}
NO_BREED = "Sem raça definida"


def _farms(db: Session, scope: Any) -> list[Farm]:
    org = _org(scope)
    if not org:
        return []
    return sorted(db.query(Farm).filter(Farm.organization_id == org).all(), key=lambda f: name_key(f.name))


def _farm(db: Session, scope: Any, farm_id: Any) -> Farm:
    try:
        key = int(farm_id)
    except (TypeError, ValueError):
        key = 0
    farm = next((f for f in _farms(db, scope) if f.id == key), None)
    if farm is None:
        raise AreaRecordError("Não achei essa fazenda no SiSFarm. Atualize a página.")
    return farm


def farm_id_of(db: Session, scope: Any, farm_id: Any) -> int:
    return _farm(db, scope, farm_id).id


def _geometry(farm: Farm):
    raw = (farm.boundary_geojson or "").strip()
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if isinstance(data, dict) and data.get("type") == "FeatureCollection":
        feats = [f for f in data.get("features") or [] if isinstance(f, dict) and f.get("geometry")]
        data = feats[0]["geometry"] if len(feats) == 1 else ({"type": "GeometryCollection", "geometries": [f["geometry"] for f in feats]} if feats else None)
    elif isinstance(data, dict) and data.get("type") == "Feature":
        data = data.get("geometry")
    return data if isinstance(data, dict) and data.get("type") else None


def _num(value) -> float | None:
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


def _imported(db: Session, scope: Any) -> dict[int, AreaProperty]:
    """Fazenda que já virou imóvel: ligada pelo campo novo ou, nos antigos, com o mesmo CAR."""
    props = list_properties(db, scope)
    out: dict[int, AreaProperty] = {}
    by_car = {digits(p.car_number): p for p in props if digits(p.car_number)}
    for p in props:
        if p.sisfarm_farm_id:
            out.setdefault(p.sisfarm_farm_id, p)
    for f in _farms(db, scope):
        car = digits(f.car_registration_number)
        if f.id not in out and car and car in by_car:
            out[f.id] = by_car[car]
    return out


def farms(db: Session, scope: Any) -> list[dict]:
    """Lista para escolher no Novo imóvel: o que cada fazenda tem para trazer e se já virou imóvel."""
    done = _imported(db, scope)
    out = []
    for f in _farms(db, scope):
        area = _num(f.total_area)
        prop = done.get(f.id)
        out.append({
            "id": f.id, "name": format_name(f.name or ""), "location": (f.location or "").strip(),
            "area_ha": area,
            "has": {"car": bool((f.car_registration_number or "").strip()), "perimeter": _geometry(f) is not None,
                    "ccir": bool((f.ccir_number or "").strip()), "registration": bool((f.property_registration_number or "").strip())},
            "property": {"id": prop.id, "client_id": prop.client_id, "name": prop.name} if prop else None,
        })
    return out


def farm_data(db: Session, scope: Any, farm_id: Any) -> dict:
    """Os dados da fazenda no formato do formulário do imóvel."""
    from app.services import area_analysis

    f = _farm(db, scope, farm_id)
    perimeter = None
    geom = _geometry(f)
    if geom is not None:
        try:
            p = area_analysis.describe_perimeter(geom, source="SiSFarm", location=f.location or "")
            perimeter = {"geometry": p["geometry"], "area_ha": p["area_ha"], "area_label": p["area_label"]}
        except Exception:  # perímetro que não forma área fica para a pessoa informar
            perimeter = None
    rl = _num(f.car_legal_reserve_ha)
    app = _num(f.car_app_ha)
    return {
        "farm_id": f.id, "name": format_name(f.name or ""), "location": (f.location or "").strip(),
        "declared_area_ha": _num(f.total_area), "car_number": (f.car_registration_number or "").strip().upper(),
        "ccir_number": digits(f.ccir_number), "itr_number": (f.itr_registration_number or "").strip(),
        "registration": (f.property_registration_number or "").strip(), "registry_office": (f.registry_office or "").strip(),
        "legal_reserve_ha": rl, "app_ha": app, "activities": (f.activities or "").strip(),
        "perimeter": perimeter,
    }


# --------------------------------------------------------------------------- rebanho


def _category(animal: LivestockAnimal, today: date) -> str:
    key = livestock_herd.category(animal, today)
    if key == "bezerro":
        return "Bezerras" if animal.sex == "F" else "Bezerros"
    return CATEGORY.get(key, "Bois")


def _breed(raw: str | None) -> str:
    text = (raw or "").strip()
    if not text:
        return NO_BREED
    known = area_livestock.SPECIES["Bovino"][2]
    return next((k for k in known if name_key(k) == name_key(text)), text[:1].upper() + text[1:40])


def _value(values: dict, category: str, breed: str) -> float:
    c = (values.get("Bovino") or {}).get(category) or {}
    return float((c.get("racas") or {}).get(breed) or c.get("v") or 0)


ORDER = ["Matrizes", "Novilhas", "Bezerras", "Touros", "Bois", "Garrotes", "Bezerros"]


def herd(db: Session, scope: Any, farm_id: Any, today: date | None = None) -> dict:
    """Bovinos ativos da fazenda, agrupados por categoria e raça, com idade média e valor das Configurações."""
    today = today or date.today()
    f = _farm(db, scope, farm_id)
    animals = db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == f.id, LivestockAnimal.status == "ativo").all()
    groups: dict[tuple[str, str], dict] = defaultdict(lambda: {"n": 0, "ages": []})
    for a in animals:
        g = groups[(_category(a, today), _breed(a.breed))]
        g["n"] += 1
        months = livestock_herd.age_months(a.birth_date, today)
        if months is not None:
            g["ages"].append(months)
    values = area_animal_values.table(db, scope)
    rows = []
    for (cat, breed), g in groups.items():
        rows.append({"category": cat, "breed": breed, "quantity": g["n"],
                     "age_months": round(sum(g["ages"]) / len(g["ages"])) if g["ages"] else None,
                     "unit_value": _value(values, cat, breed)})
    rows.sort(key=lambda r: (ORDER.index(r["category"]) if r["category"] in ORDER else 99, -r["quantity"], r["breed"]))
    return {"farm": {"id": f.id, "name": format_name(f.name or "")}, "animals": len(animals), "groups": rows}


def import_herd(db: Session, scope: Any, client_id: Any, data: dict, user_email: str = "") -> int:
    """Grava os grupos marcados na relação do cliente. `replace` tira antes os grupos que já estão naquele imóvel."""
    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.")
    client = area_livestock._client(db, scope, client_id)
    picked = [g for g in data.get("groups") or [] if isinstance(g, dict)]
    if not picked:
        raise AreaRecordError("Marque pelo menos um grupo de animais.")
    _farm(db, scope, data.get("farm_id"))  # a fazenda precisa ser da organização
    probe = {"place": data.get("place")}
    property_id, place = area_livestock._place(db, scope, client, probe)
    rows = area_livestock._rows(db, scope, AreaLivestockGroup, client)
    if data.get("replace"):
        same = [g for g in rows.all() if (g.property_id and g.property_id == property_id) or (not g.property_id and name_key(g.place) == name_key(place))]
        for g in same:
            db.delete(g)
        db.flush()
    if rows.count() + len(picked) > area_livestock.MAX_GROUPS:
        raise AreaRecordError(f"A relação aceita até {area_livestock.MAX_GROUPS} grupos. Junte os animais iguais.")
    for g in picked:
        label = f"{g.get('category') or ''} {g.get('breed') or ''}".strip()
        try:
            area_livestock.save_group(db, scope, client.id, {
                "place": place, "species": "Bovino", "category": g.get("category"), "breed": g.get("breed"),
                "quantity": g.get("quantity"), "age_months": g.get("age_months"), "unit_value": g.get("unit_value"),
                "all_mine": True, "pledgeable": True, "lien": "nao",
            }, user_email)
        except AreaRecordError as exc:
            raise AreaRecordError(f"{label}: {exc}") from exc
    return len(picked)


def available(db: Session, scope: Any) -> bool:
    return bool(_farms(db, scope))

