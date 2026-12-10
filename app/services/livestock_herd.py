"""Pecuária (etapa 1): regras de pastos, lotes, animais e movimentações.

- Categoria sai da idade e do sexo (nada é gravado): até 12 meses bezerro(a); fêmea que já pariu é
  vaca, senão novilha; macho reprodutor é touro, até 24 meses garrote, depois boi. Sem data de
  nascimento vale a categoria informada na entrada (``category_hint``).
- Lotação em UA/ha: com pesagem, o animal vale peso ÷ 450 kg; sem pesagem, a fração da categoria.
- Toda movimentação tem prévia (``confirm=False`` devolve o antes → depois) e só grava confirmada.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import LivestockAnimal, LivestockLot, LivestockMovement, LivestockPasture, LivestockWeighing, livestock_movement_animals
from app.models.user import User
from app.services import livestock

CATEGORIES: tuple[tuple[str, str], ...] = (
    ("vaca", "Vacas"), ("bezerro", "Bezerros"), ("novilha", "Novilhas"),
    ("garrote", "Garrotes"), ("boi", "Bois"), ("touro", "Touros"),
)
CATEGORY_KEYS = tuple(k for k, _ in CATEGORIES)
CATEGORY_PLURAL = dict(CATEGORIES)
UA = {"bezerro": 0.3, "novilha": 0.7, "garrote": 0.7, "vaca": 1.0, "boi": 1.0, "touro": 1.3}
SEXES = {"F": "Fêmea", "M": "Macho"}
ORIGINS = {"nascido": "Nascido na fazenda", "comprado": "Comprado", "existente": "Já estava na fazenda"}
DEATH_CAUSES = ("Raio", "Picada de cobra", "Doença", "Parto", "Acidente", "Planta tóxica", "Não sei")
GRASSES = ("Braquiária (Marandu)", "Braquiária (Decumbens)", "Braquiária (Piatã)", "Mombaça", "Tanzânia", "Tifton", "Coast-cross", "Capim nativo", "Outro")
WATERS = ("Bebedouro", "Córrego", "Represa", "Cacimba", "Sem água")
KINDS = {
    "nascimento": ("Nascimento", "ok"),
    "morte": ("Morte", "err"),
    "troca_pasto": ("Troca de pasto", "info"),
    "troca_lote": ("Troca de lote", "mute"),
    "transferencia": ("Transferência", "brown"),
    "entrada": ("Entrada", "brown"),
    "venda": ("Venda", "ok"),
}
STATUS_LABELS = {"ativo": "No rebanho", "morto": "Morto", "transferido": "Transferido", "vendido": "Vendido"}


class HerdError(ValueError):
    """Erro com mensagem pronta para o produtor."""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _clean(value, size: int | None = None) -> str | None:
    text = " ".join(str(value or "").split())
    if not text:
        return None
    return text[:size] if size else text


def _num(value, label: str) -> float | None:
    if value in (None, ""):
        return None
    raw = str(value).strip().replace(" ", "")
    if "," in raw:
        raw = raw.replace(".", "").replace(",", ".")
    try:
        number = float(raw)
    except ValueError:
        raise HerdError(f"Confira {label}.") from None
    if number < 0:
        raise HerdError(f"{label[0].upper()}{label[1:]} não pode ser negativo.")
    return number


def parse_day(value, label: str = "a data") -> date:
    if isinstance(value, date):
        return value
    raw = str(value or "").strip()
    try:
        if "/" in raw:
            d, m, y = raw.split("/")
            return date(int(y), int(m), int(d))
        return date.fromisoformat(raw)
    except (TypeError, ValueError):
        raise HerdError(f"Confira {label}.") from None


def fmt_num(value, digits: int = 1) -> str:
    text = f"{float(value or 0):,.{digits}f}"
    return text.replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_int(value) -> str:
    return f"{int(value or 0):,}".replace(",", ".")


def fmt_day(value: date | None, year: bool = True) -> str:
    if not value:
        return "—"
    return value.strftime("%d/%m/%Y" if year else "%d/%m")


# ---------------------------------------------------------------- fazenda


def farm_for(db: Session, user, requested_id=None, session=None) -> Farm | None:
    """Fazenda com pecuária em uso: a pedida, a lembrada na sessão, a ativa ou a primeira."""
    farms = livestock.livestock_farms(db, getattr(user, "organization_id", None))
    if not farms:
        return None
    by_id = {f.id: f for f in farms}
    for candidate in (requested_id, (session or {}).get("livestock_farm_id"), getattr(user, "active_farm_id", None)):
        try:
            key = int(candidate)
        except (TypeError, ValueError):
            continue
        if key in by_id:
            if session is not None:
                session["livestock_farm_id"] = key
            return by_id[key]
    return farms[0]


# ---------------------------------------------------------------- categoria e idade


def age_months(birth: date | None, today: date) -> int | None:
    if not birth:
        return None
    months = (today.year - birth.year) * 12 + today.month - birth.month - (1 if today.day < birth.day else 0)
    return max(months, 0)


def category(animal: LivestockAnimal, today: date) -> str:
    if getattr(animal, "category_fixed", False) and (animal.category_hint or "").strip() in UA:
        return animal.category_hint.strip()  # escolhida pelo produtor: não muda com a idade
    months = age_months(animal.birth_date, today)
    if months is None:
        hint = (animal.category_hint or "").strip()
        if hint in UA:
            return hint
        if animal.sex == "F":
            return "vaca" if animal.has_calved else "novilha"
        return "touro" if animal.is_breeder else "boi"
    if animal.sex == "F":
        if animal.has_calved:
            return "vaca"
        return "bezerro" if months < 12 else "novilha"
    if animal.is_breeder and months >= 12:
        return "touro"
    if months < 12:
        return "bezerro"
    return "garrote" if months < 24 else "boi"


def category_label(animal: LivestockAnimal, key: str) -> str:
    if key == "bezerro":
        return "Bezerra" if animal.sex == "F" else "Bezerro"
    return {"vaca": "Vaca", "novilha": "Novilha", "garrote": "Garrote", "boi": "Boi", "touro": "Touro"}[key]


def age_label(animal: LivestockAnimal, today: date) -> str:
    months = age_months(animal.birth_date, today)
    if months is None:
        return "—"
    prefix = "cerca de " if animal.birth_estimated else ""
    if months < 1:
        days = (today - animal.birth_date).days
        return f"{days} dia{'s' if days != 1 else ''}"
    if months < 36:
        return f"{prefix}{months} {'mês' if months == 1 else 'meses'}"
    return f"{prefix}{months // 12} anos"


def tag_label(animal: LivestockAnimal) -> str:
    return animal.tag or "Sem brinco"


# ---------------------------------------------------------------- consultas


def _active(db: Session, farm: Farm) -> list[LivestockAnimal]:
    return db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo").all()


def _pastures(db: Session, farm: Farm, *, only_active: bool = True) -> list[LivestockPasture]:
    q = db.query(LivestockPasture).filter(LivestockPasture.farm_id == farm.id)
    if only_active:
        q = q.filter(LivestockPasture.is_active.is_(True))
    return q.order_by(LivestockPasture.name).all()


def _lots(db: Session, farm: Farm) -> list[LivestockLot]:
    return db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id, LivestockLot.is_active.is_(True)).order_by(LivestockLot.name).all()


UA_KG = 450.0


def last_weights(db: Session, farm_id: int, animal_ids=None) -> dict[int, tuple[date, float]]:
    """Última pesagem de cada animal: {animal_id: (data, kg)}."""
    q = db.query(LivestockWeighing.animal_id, LivestockWeighing.weigh_date, LivestockWeighing.weight_kg, LivestockWeighing.id).filter(LivestockWeighing.farm_id == farm_id)
    if animal_ids is not None:
        ids = list(animal_ids)
        if not ids:
            return {}
        q = q.filter(LivestockWeighing.animal_id.in_(ids))
    out: dict[int, tuple[date, float, int]] = {}
    for aid, day, kg, wid in q.all():
        cur = out.get(aid)
        if cur is None or (day, wid) > (cur[0], cur[2]):
            out[aid] = (day, float(kg), wid)
    return {k: (v[0], v[1]) for k, v in out.items()}


def ua_of(a: LivestockAnimal, today: date, kg: dict | None = None) -> float:
    w = (kg or {}).get(a.id)
    return w[1] / UA_KG if w else UA[category(a, today)]


def _kg(db: Session, animals) -> dict:
    animals = list(animals)
    return last_weights(db, animals[0].farm_id, [a.id for a in animals]) if animals else {}


def _load(animals, today: date, kg: dict | None = None) -> dict[int | None, dict]:
    load: dict[int | None, dict] = defaultdict(lambda: {"heads": 0, "ua": 0.0})
    for a in animals:
        slot = load[a.pasture_id]
        slot["heads"] += 1
        slot["ua"] += ua_of(a, today, kg)
    return load


def _rate(ua: float, area) -> float | None:
    area = float(area or 0)
    return ua / area if area > 0 else None


def _rate_text(rate: float | None) -> str:
    return "—" if rate is None else f"{fmt_num(rate, 2)} UA/ha"


def _last_exit(db: Session, farm: Farm) -> dict[int, date]:
    rows = (
        db.query(LivestockMovement.from_pasture_id, func.max(LivestockMovement.move_date))
        .filter(LivestockMovement.farm_id == farm.id, LivestockMovement.from_pasture_id.isnot(None))
        .group_by(LivestockMovement.from_pasture_id).all()
    )
    return {pid: day for pid, day in rows}


def _last_entry(db: Session, farm: Farm) -> dict[int, date]:
    rows = (
        db.query(LivestockMovement.to_pasture_id, func.max(LivestockMovement.move_date))
        .filter(LivestockMovement.farm_id == farm.id, LivestockMovement.to_pasture_id.isnot(None))
        .group_by(LivestockMovement.to_pasture_id).all()
    )
    return {pid: day for pid, day in rows}


def pasture_rows(db: Session, farm: Farm, today: date, animals=None) -> list[dict]:
    animals = _active(db, farm) if animals is None else animals
    load = _load(animals, today, _kg(db, animals))
    lots = _lots(db, farm)
    lots_by_pasture: dict[int, list[LivestockLot]] = defaultdict(list)
    for lot in lots:
        if lot.pasture_id:
            lots_by_pasture[lot.pasture_id].append(lot)
    heads_by_lot = Counter(a.lot_id for a in animals)
    exits, entries = _last_exit(db, farm), _last_entry(db, farm)
    rows = []
    for p in _pastures(db, farm):
        slot = load.get(p.id, {"heads": 0, "ua": 0.0})
        rate = _rate(slot["ua"], p.area_ha)
        cap = float(p.capacity_ua_ha) if p.capacity_ua_ha is not None else None
        occupied = slot["heads"] > 0
        over = bool(occupied and cap and rate is not None and rate > cap + 1e-9)
        since = min((lot.pasture_since for lot in lots_by_pasture.get(p.id, []) if lot.pasture_since), default=None) or entries.get(p.id)
        rest_from = exits.get(p.id)
        if occupied:
            status, tone = ("Acima da capacidade", "warn") if over else ("Ocupado", "info")
            days = (today - since).days + 1 if since else None
            when = f"{days}º dia" if days else ""
        else:
            status, tone = "Descanso", "ok"
            days = (today - rest_from).days if rest_from else None
            when = f"{days} dias de descanso" if days is not None else "sem uso registrado"
        lot_names = [lot.name for lot in lots_by_pasture.get(p.id, [])]
        rows.append({
            "id": p.id, "name": p.name, "grass": p.grass or "—", "area": float(p.area_ha or 0),
            "area_text": f"{fmt_num(p.area_ha, 2 if float(p.area_ha or 0) < 10 else 1)} ha" if p.area_ha else "—",
            "capacity": cap, "capacity_text": _rate_text(cap), "water": p.water or "—",
            "heads": slot["heads"], "ua": round(slot["ua"], 1), "rate": rate, "rate_text": _rate_text(rate) if occupied else "0 UA/ha",
            "fill": min(rate / cap, 1.0) if (rate and cap) else 0.0, "over": over,
            "status": status, "tone": tone, "when": when, "days": days,
            "since": fmt_day(since) if occupied and since else "—",
            "rest_from": fmt_day(rest_from) if rest_from else "—",
            "lots": ", ".join(f"{n} · {heads_by_lot.get(l.id, 0)} cab" for n, l in zip(lot_names, lots_by_pasture.get(p.id, []))) or ("Animais avulsos" if occupied else "Sem gado"),
            "geometry": _geometry(p.boundary_geojson), "notes": p.notes or "",
        })
    return rows


def _geometry(raw: str | None):
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


# ---------------------------------------------------------------- cadastros


@dataclass
class PastureData:
    name: str
    grass: str | None = None
    area_ha: float | None = None
    capacity_ua_ha: float | None = None
    water: str | None = None
    boundary_geojson: str | None = None
    notes: str | None = None


def pasture_data(payload: dict) -> PastureData:
    geometry = payload.get("boundary_geojson")
    if isinstance(geometry, dict):
        geometry = json.dumps(geometry)
    if geometry:
        try:
            parsed = json.loads(geometry)
        except (TypeError, ValueError):
            raise HerdError("O desenho do pasto não foi entendido. Desenhe de novo.") from None
        if not isinstance(parsed, dict) or parsed.get("type") not in ("Polygon", "MultiPolygon", "Feature"):
            raise HerdError("O desenho do pasto não foi entendido. Desenhe de novo.")
    return PastureData(
        name=_clean(payload.get("name"), 120) or "", grass=_clean(payload.get("grass"), 80),
        area_ha=_num(payload.get("area_ha"), "a área"), capacity_ua_ha=_num(payload.get("capacity_ua_ha"), "a capacidade"),
        water=_clean(payload.get("water"), 40), boundary_geojson=geometry or None, notes=_clean(payload.get("notes")),
    )


def save_pasture(db: Session, farm: Farm, data: PastureData, pasture_id: int | None = None) -> LivestockPasture:
    if not data.name:
        raise HerdError("Dê um nome ao pasto.")
    if not data.area_ha:
        raise HerdError("Informe a área do pasto em hectares (ou desenhe no mapa).")
    if data.capacity_ua_ha is not None and data.capacity_ua_ha > 20:
        raise HerdError("A capacidade parece alta demais. Use UA por hectare (ex.: 2,2).")
    clash = db.query(LivestockPasture.id).filter(LivestockPasture.farm_id == farm.id, func.lower(LivestockPasture.name) == data.name.lower())
    if pasture_id:
        clash = clash.filter(LivestockPasture.id != pasture_id)
    if clash.first():
        raise HerdError(f"Já existe um pasto chamado {data.name} nesta fazenda.")
    if pasture_id:
        pasture = _get(db, LivestockPasture, farm, pasture_id, "Pasto não encontrado.")
        pasture.version = (pasture.version or 1) + 1
    else:
        pasture = LivestockPasture(organization_id=farm.organization_id, farm_id=farm.id, created_at=_now())
        db.add(pasture)
    for field in ("name", "grass", "area_ha", "capacity_ua_ha", "water", "boundary_geojson", "notes"):
        setattr(pasture, field, getattr(data, field))
    pasture.is_active = True
    pasture.updated_at = _now()
    db.flush()
    return pasture


def archive_pasture(db: Session, farm: Farm, pasture_id: int) -> str:
    pasture = _get(db, LivestockPasture, farm, pasture_id, "Pasto não encontrado.")
    heads = db.query(func.count(LivestockAnimal.id)).filter(LivestockAnimal.pasture_id == pasture.id, LivestockAnimal.status == "ativo").scalar()
    if heads:
        raise HerdError(f"O {pasture.name} ainda tem {heads} animais. Mude o gado de pasto antes de tirar o pasto da lista.")
    pasture.is_active = False
    pasture.updated_at = _now()
    pasture.version = (pasture.version or 1) + 1
    db.query(LivestockLot).filter(LivestockLot.pasture_id == pasture.id).update({LivestockLot.pasture_id: None})
    return pasture.name


def save_lot(db: Session, farm: Farm, payload: dict, today: date, lot_id: int | None = None) -> LivestockLot:
    name = _clean(payload.get("name"), 80)
    if not name:
        raise HerdError("Dê um nome ao lote.")
    clash = db.query(LivestockLot.id).filter(LivestockLot.farm_id == farm.id, func.lower(LivestockLot.name) == name.lower(), LivestockLot.is_active.is_(True))
    if lot_id:
        clash = clash.filter(LivestockLot.id != lot_id)
    if clash.first():
        raise HerdError(f"Já existe um lote chamado {name}.")
    pasture_id = _opt_id(payload.get("pasture_id"))
    if pasture_id:
        _get(db, LivestockPasture, farm, pasture_id, "Pasto não encontrado.")
    if lot_id:
        lot = _get(db, LivestockLot, farm, lot_id, "Lote não encontrado.")
        lot.version = (lot.version or 1) + 1
        if lot.pasture_id != pasture_id:
            raise HerdError("Para mudar o lote de pasto, use Mover lote: assim o gado e o histórico acompanham.")
    else:
        lot = LivestockLot(organization_id=farm.organization_id, farm_id=farm.id, created_at=_now(), pasture_id=pasture_id,
                           pasture_since=today if pasture_id else None)
        db.add(lot)
    lot.name = name
    lot.description = _clean(payload.get("description"), 200)
    lot.is_active = True
    lot.updated_at = _now()
    db.flush()
    return lot


def _opt_id(value) -> int | None:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def _get(db: Session, model, farm: Farm, obj_id, message: str):
    obj = db.get(model, _opt_id(obj_id) or 0)
    if obj is None or obj.farm_id != farm.id:
        raise HerdError(message)
    return obj


def _tag_taken(db: Session, farm: Farm, tag: str | None, exclude_id: int | None = None) -> bool:
    if not tag:
        return False
    q = db.query(LivestockAnimal.id).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.tag == tag)
    if exclude_id:
        q = q.filter(LivestockAnimal.id != exclude_id)
    return q.first() is not None


def find_by_tag(db: Session, farm: Farm, tag: str | None) -> LivestockAnimal | None:
    if not tag:
        return None
    return db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.tag == tag).first()


def _animal_fields(db: Session, farm: Farm, payload: dict, today: date, animal_id: int | None = None) -> dict:
    tag = _clean(payload.get("tag"), 30)
    if tag and _tag_taken(db, farm, tag, animal_id):
        raise HerdError(f"Já existe um animal com o brinco {tag} no rebanho.")
    sex = str(payload.get("sex") or "").upper()[:1]
    if sex not in SEXES:
        raise HerdError("Escolha o sexo do animal.")
    birth = parse_day(payload["birth_date"], "a data de nascimento") if payload.get("birth_date") else None
    if birth and birth > today:
        raise HerdError("A data de nascimento não pode ser depois de hoje.")
    hint = _clean(payload.get("category_hint"), 20)
    fixed = payload.get("category_mode") == "manual"
    if fixed and (hint not in UA or (hint in ("novilha", "vaca") and sex != "F") or (hint in ("garrote", "boi", "touro") and sex != "M")):
        raise HerdError("Escolha a categoria do animal (combinando com o sexo).")
    if not birth and hint not in UA:
        raise HerdError("Informe a data de nascimento (pode ser aproximada) ou a categoria do animal.")
    mother_id = _opt_id(payload.get("mother_id"))
    mother_tag = _clean(payload.get("mother_tag"), 30)
    if not mother_id and mother_tag:
        mother = find_by_tag(db, farm, mother_tag)
        mother_id = mother.id if mother and mother.sex == "F" else None
    lot_id = _opt_id(payload.get("lot_id"))
    lot = _get(db, LivestockLot, farm, lot_id, "Lote não encontrado.") if lot_id else None
    pasture_id = _opt_id(payload.get("pasture_id")) or (lot.pasture_id if lot else None)
    if pasture_id:
        _get(db, LivestockPasture, farm, pasture_id, "Pasto não encontrado.")
    return {
        "tag": tag, "sisbov": _clean(payload.get("sisbov"), 30), "sex": sex, "birth_date": birth,
        "birth_estimated": bool(payload.get("birth_estimated")), "category_hint": hint if (fixed or not birth) else None, "category_fixed": fixed,
        "breed": _clean(payload.get("breed"), 60), "marks": _clean(payload.get("marks"), 160),
        "lot_id": lot_id, "pasture_id": pasture_id, "mother_id": mother_id,
        "mother_tag": None if mother_id else mother_tag, "father": _clean(payload.get("father"), 80),
        "is_breeder": bool(payload.get("is_breeder")) and sex == "M",
        "has_calved": bool(payload.get("has_calved")) and sex == "F" or (hint == "vaca" and not birth),
        "notes": _clean(payload.get("notes")),
    }


def create_animal(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date) -> LivestockAnimal:
    fields = _animal_fields(db, farm, payload, today)
    origin = payload.get("origin") if payload.get("origin") in ORIGINS else "existente"
    animal = LivestockAnimal(organization_id=farm.organization_id, farm_id=farm.id, origin=origin, status="ativo", created_at=_now(), updated_at=_now(), **fields)
    db.add(animal)
    db.flush()
    _record(db, farm, "entrada" if origin != "nascido" else "nascimento", today, [animal], user_id,
            to_pasture_id=animal.pasture_id, to_lot_id=animal.lot_id, details="Cadastro individual")
    return animal


def update_animal(db: Session, farm: Farm, animal_id: int, payload: dict, today: date) -> LivestockAnimal:
    animal = _get(db, LivestockAnimal, farm, animal_id, "Animal não encontrado.")
    fields = _animal_fields(db, farm, {**payload, "lot_id": animal.lot_id, "pasture_id": animal.pasture_id}, today, animal.id)
    for key in ("tag", "sisbov", "sex", "birth_date", "birth_estimated", "category_hint", "category_fixed", "breed", "marks", "mother_id", "mother_tag", "father", "is_breeder", "has_calved", "notes"):
        setattr(animal, key, fields[key])
    animal.updated_at = _now()
    animal.version = (animal.version or 1) + 1
    return animal


def _record(db: Session, farm: Farm, kind: str, day: date, animals, user_id, **extra) -> LivestockMovement:
    mv = LivestockMovement(organization_id=farm.organization_id, farm_id=farm.id, kind=kind, move_date=day, head_count=len(animals),
                           created_by_user_id=user_id, created_at=_now(), updated_at=_now(), **extra)
    mv.animals = list(animals)
    db.add(mv)
    db.flush()
    return mv


# ---------------------------------------------------------------- movimentações (prévia e confirmação)


def _pick_animals(db: Session, farm: Farm, payload: dict) -> tuple[list[LivestockAnimal], LivestockLot | None]:
    ids = [i for i in (_opt_id(v) for v in (payload.get("animal_ids") or [])) if i]
    lot_id = _opt_id(payload.get("lot_id"))
    if ids:
        animals = db.query(LivestockAnimal).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.id.in_(ids)).all()
        if len(animals) != len(set(ids)):
            raise HerdError("Algum animal escolhido não está mais no rebanho. Atualize a página.")
        return animals, None
    if lot_id:
        lot = _get(db, LivestockLot, farm, lot_id, "Lote não encontrado.")
        animals = db.query(LivestockAnimal).filter(LivestockAnimal.lot_id == lot.id, LivestockAnimal.status == "ativo").all()
        return animals, lot
    raise HerdError("Escolha os animais ou o lote.")


def _pasture_impact(db: Session, farm: Farm, animals, moving, to_pasture: LivestockPasture | None, today: date):
    """Linhas de antes → depois dos pastos de onde o gado sai e para onde vai."""
    kg = _kg(db, animals)
    load = _load(animals, today, kg)
    lines, warnings = [], []
    moving_ua: dict[int | None, float] = defaultdict(float)
    moving_heads: Counter = Counter()
    for a in moving:
        if to_pasture and a.pasture_id == to_pasture.id:
            continue
        moving_ua[a.pasture_id] += ua_of(a, today, kg)
        moving_heads[a.pasture_id] += 1
    pastures = {p.id: p for p in _pastures(db, farm, only_active=False)}
    for pid, ua in moving_ua.items():
        if pid is None:
            continue
        p = pastures.get(pid)
        before = load[pid]["ua"]
        after_heads = load[pid]["heads"] - moving_heads[pid]
        tail = " · entra em descanso" if after_heads == 0 else ""
        lines.append({"label": p.name if p else "Pasto", "value": f"{_rate_text(_rate(before, p.area_ha) or 0)} → {_rate_text(_rate(before - ua, p.area_ha) or 0)}{tail}"})
    if to_pasture:
        add = sum(moving_ua.values())
        before = load[to_pasture.id]["ua"]
        after = _rate(before + add, to_pasture.area_ha)
        label = to_pasture.name
        lines.append({"label": label, "value": f"{_rate_text(_rate(before, to_pasture.area_ha) or 0)} → {_rate_text(after)}"})
        cap = float(to_pasture.capacity_ua_ha or 0)
        if cap and after and after > cap + 1e-9:
            warnings.append(f"O {to_pasture.name} aguenta até {fmt_num(cap)} UA/ha e fica {round((after / cap - 1) * 100)}% acima.")
    return lines, warnings


def _cat_counts(animals, today: date) -> Counter:
    return Counter(category(a, today) for a in animals)


def movement(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date, *, confirm: bool) -> dict:
    kind = payload.get("kind")
    if kind not in ("nascimento", "morte", "troca_pasto", "troca_lote", "transferencia"):
        raise HerdError("Escolha o tipo de movimento.")
    day = parse_day(payload.get("date") or today)
    if day > today:
        raise HerdError("A data não pode ser depois de hoje.")
    animals = _active(db, farm)
    counts = _cat_counts(animals, today)
    lines: list[dict] = []
    warnings: list[str] = []

    if kind == "nascimento":
        mother = _get(db, LivestockAnimal, farm, payload.get("mother_id"), "Escolha a mãe pelo brinco.")
        if mother.status != "ativo" or mother.sex != "F":
            raise HerdError("A mãe precisa ser uma fêmea do rebanho.")
        sex = str(payload.get("sex") or "").upper()[:1]
        if sex not in SEXES:
            raise HerdError("Escolha o sexo do bezerro.")
        tag = _clean(payload.get("tag"), 30)
        if tag and _tag_taken(db, farm, tag):
            raise HerdError(f"Já existe um animal com o brinco {tag}.")
        lines.append({"label": "Bezerros", "value": f"{fmt_int(counts['bezerro'])} → {fmt_int(counts['bezerro'] + 1)}"})
        if mother.pasture_id:
            here = sum(1 for a in animals if a.pasture_id == mother.pasture_id)
            lines.append({"label": mother.pasture.name, "value": f"{here} → {here + 1} cabeças"})
        if not mother.has_calved and category(mother, today) != "vaca":
            lines.append({"label": f"Mãe {tag_label(mother)}", "value": "passa a vaca"})
        if not confirm:
            return {"lines": lines, "warnings": warnings}
        calf = LivestockAnimal(
            organization_id=farm.organization_id, farm_id=farm.id, tag=tag, sex=sex, birth_date=day, breed=mother.breed,
            lot_id=mother.lot_id, pasture_id=mother.pasture_id, mother_id=mother.id, father=_clean(payload.get("father"), 80),
            origin="nascido", status="ativo", created_at=_now(), updated_at=_now(),
        )
        db.add(calf)
        mother.has_calved = True
        mother.version = (mother.version or 1) + 1
        mother.updated_at = _now()
        db.flush()
        _record(db, farm, "nascimento", day, [calf], user_id, to_pasture_id=calf.pasture_id, to_lot_id=calf.lot_id,
                details=f"Mãe {tag_label(mother)}")
        return {"message": f"{'Bezerro' if sex == 'M' else 'Bezerra'} registrad{'o' if sex == 'M' else 'a'}.", "animal_id": calf.id}

    picked, lot = _pick_animals(db, farm, payload)
    if not picked:
        raise HerdError("O lote escolhido não tem animais.")
    who = f"Lote {lot.name} · {len(picked)} cabeças" if lot else (f"{len(picked)} animais" if len(picked) > 1 else f"Brinco {tag_label(picked[0])}")

    if kind == "morte":
        cause = _clean(payload.get("cause"), 80)
        if not cause:
            raise HerdError("Escolha a causa da morte (pode ser Não sei).")
        lost = _cat_counts(picked, today)
        for key in CATEGORY_KEYS:
            if lost[key]:
                lines.append({"label": CATEGORY_PLURAL[key], "value": f"{fmt_int(counts[key])} → {fmt_int(counts[key] - lost[key])}"})
        if not confirm:
            return {"lines": lines, "warnings": warnings, "who": who}
        for a in picked:
            a.status, a.exit_date, a.exit_cause = "morto", day, cause
            a.version = (a.version or 1) + 1
            a.updated_at = _now()
        _record(db, farm, "morte", day, picked, user_id, from_pasture_id=picked[0].pasture_id, cause=cause,
                details=_clean(payload.get("notes"), 300))
        return {"message": f"Morte registrada ({who.lower() if lot else who}). A ficha continua guardada."}

    if kind == "troca_pasto":
        to_pasture = _get(db, LivestockPasture, farm, payload.get("to_pasture_id"), "Escolha o pasto de destino.")
        if all(a.pasture_id == to_pasture.id for a in picked):
            raise HerdError(f"Esses animais já estão no {to_pasture.name}.")
        lines, warnings = _pasture_impact(db, farm, animals, picked, to_pasture, today)
        if not confirm:
            return {"lines": lines, "warnings": warnings, "who": who}
        sources = Counter(a.pasture_id for a in picked)
        from_id = sources.most_common(1)[0][0]
        for a in picked:
            a.pasture_id = to_pasture.id
            a.version = (a.version or 1) + 1
            a.updated_at = _now()
        if lot:
            lot.pasture_id, lot.pasture_since = to_pasture.id, day
            lot.version = (lot.version or 1) + 1
            lot.updated_at = _now()
        _record(db, farm, "troca_pasto", day, picked, user_id, lot_id=lot.id if lot else None,
                from_pasture_id=from_id, to_pasture_id=to_pasture.id)
        return {"message": f"{who} no {to_pasture.name}."}

    if kind == "troca_lote":
        to_lot = _get(db, LivestockLot, farm, payload.get("to_lot_id"), "Escolha o lote de destino.")
        moving = [a for a in picked if a.lot_id != to_lot.id]
        if not moving:
            raise HerdError(f"Esses animais já estão no lote {to_lot.name}.")
        lines.append({"label": f"Lote {to_lot.name}", "value": f"{sum(1 for a in animals if a.lot_id == to_lot.id)} → {sum(1 for a in animals if a.lot_id == to_lot.id) + len(moving)} cabeças"})
        target_pasture = to_lot.pasture if to_lot.pasture_id else None
        if target_pasture:
            more, warnings = _pasture_impact(db, farm, animals, moving, target_pasture, today)
            lines += more
        if not confirm:
            return {"lines": lines, "warnings": warnings, "who": who}
        from_lot = Counter(a.lot_id for a in moving).most_common(1)[0][0]
        from_pasture = Counter(a.pasture_id for a in moving).most_common(1)[0][0]
        for a in moving:
            a.lot_id = to_lot.id
            if target_pasture:
                a.pasture_id = target_pasture.id
            a.version = (a.version or 1) + 1
            a.updated_at = _now()
        _record(db, farm, "troca_lote", day, moving, user_id, from_lot_id=from_lot, to_lot_id=to_lot.id,
                from_pasture_id=from_pasture if target_pasture and from_pasture != target_pasture.id else None,
                to_pasture_id=target_pasture.id if target_pasture and from_pasture != target_pasture.id else None)
        return {"message": f"{len(moving)} {'animal passou' if len(moving) == 1 else 'animais passaram'} para o lote {to_lot.name}."}

    # transferência
    to_farm_id = _opt_id(payload.get("to_farm_id"))
    destination = _clean(payload.get("destination"), 160)
    gta = _clean(payload.get("gta_number"), 40)
    to_farm = None
    if to_farm_id:
        to_farm = next((f for f in livestock.livestock_farms(db, farm.organization_id) if f.id == to_farm_id), None)
        if to_farm is None or to_farm.id == farm.id:
            raise HerdError("Escolha outra fazenda da conta com pecuária.")
    elif not destination:
        raise HerdError("Escolha a fazenda de destino ou escreva para onde o gado vai.")
    if not gta:
        warnings.append("Transporte de gado pede GTA. Anote o número para ficar no histórico.")
    if to_farm and any(_tag_taken(db, to_farm, a.tag) for a in picked if a.tag):
        raise HerdError(f"Algum brinco já existe na {to_farm.name}. Confira os brincos antes de transferir.")
    gone = _cat_counts(picked, today)
    for key in CATEGORY_KEYS:
        if gone[key]:
            lines.append({"label": f"{CATEGORY_PLURAL[key]} nesta fazenda", "value": f"{fmt_int(counts[key])} → {fmt_int(counts[key] - gone[key])}"})
    if not confirm:
        return {"lines": lines, "warnings": warnings, "who": who}
    from_pasture = picked[0].pasture_id
    for a in picked:
        if to_farm:
            a.farm_id, a.lot_id, a.pasture_id = to_farm.id, None, None
        else:
            a.status, a.exit_date, a.exit_cause = "transferido", day, destination
        a.version = (a.version or 1) + 1
        a.updated_at = _now()
    _record(db, farm, "transferencia", day, picked, user_id, lot_id=lot.id if lot else None, from_pasture_id=from_pasture,
            to_farm_id=to_farm.id if to_farm else None, destination=to_farm.name if to_farm else destination, gta_number=gta)
    if to_farm:
        _record(db, to_farm, "entrada", day, picked, user_id, destination=f"Vindos da {farm.name}", gta_number=gta,
                details="Transferência entre fazendas")
    return {"message": f"{who} transferid{'o' if len(picked) == 1 and not lot else 'os'} para {to_farm.name if to_farm else destination}."}


# ---------------------------------------------------------------- telas


def _users(db: Session, ids) -> dict[int, str]:
    ids = {i for i in ids if i}
    if not ids:
        return {}
    rows = db.query(User.id, User.name, User.email).filter(User.id.in_(ids)).all()
    return {uid: (name or email or "").split(" ")[0] for uid, name, email in rows}


MOVE_GROUPS = {"nascimento": "entrada", "entrada": "entrada", "morte": "saida", "venda": "saida", "transferencia": "saida",
               "troca_pasto": "mudanca", "troca_lote": "mudanca"}
MOVE_ICONS = {"nascimento": "baby", "entrada": "in", "morte": "cross", "venda": "coin", "transferencia": "swap", "troca_pasto": "move", "troca_lote": "tag"}
MONTHS = ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro")


def _month_end(start: date) -> date:
    return date(start.year + (start.month == 12), start.month % 12 + 1, 1)


def parse_month(value: str | None, today: date) -> date:
    """'2026-11' → 01/11/2026; vazio, inválido ou no futuro → mês de hoje."""
    try:
        y, m = (int(x) for x in str(value or "").split("-")[:2])
        start = date(y, m, 1)
    except (TypeError, ValueError):
        return today.replace(day=1)
    return min(start, today.replace(day=1))


def _initials(name: str) -> str:
    parts = [p for p in (name or "").split() if p]
    return "".join(p[0] for p in parts[:2]).upper() or "?"


def movement_rows(db: Session, farm: Farm, limit: int = 12, animal_id: int | None = None, since: date | None = None,
                  until: date | None = None, today: date | None = None) -> list[dict]:
    q = db.query(LivestockMovement).filter(LivestockMovement.farm_id == farm.id)
    if animal_id:
        q = q.join(livestock_movement_animals, livestock_movement_animals.c.movement_id == LivestockMovement.id).filter(livestock_movement_animals.c.animal_id == animal_id)
    if since:
        q = q.filter(LivestockMovement.move_date >= since)
    if until:
        q = q.filter(LivestockMovement.move_date < until)
    moves = q.order_by(LivestockMovement.move_date.desc(), LivestockMovement.id.desc()).limit(limit).all()
    names = _users(db, (m.created_by_user_id for m in moves))
    pastures = {p.id: p.name for p in _pastures(db, farm, only_active=False)}
    lots = {lot.id: lot.name for lot in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id).all()}
    rows = []
    for m in moves:
        label, tone = KINDS.get(m.kind, (m.kind, "mute"))
        frm = pastures.get(m.from_pasture_id) or (f"Lote {lots[m.from_lot_id]}" if m.from_lot_id in lots else None)
        to = pastures.get(m.to_pasture_id) or (f"Lote {lots[m.to_lot_id]}" if m.to_lot_id in lots else None) or m.destination
        if m.kind == "morte":
            detail = f"Causa: {m.cause}" + (f" · {frm}" if frm else "")
        elif m.kind in ("troca_pasto", "troca_lote", "transferencia"):
            detail = f"{frm or '—'} → {to or '—'}" + (f" · GTA {m.gta_number}" if m.gta_number else "")
        else:
            detail = " · ".join(x for x in (m.details, to and f"para {to}") if x)
        who = f"Lote {lots[m.lot_id]} · {m.head_count}" if m.lot_id in lots else (
            f"{m.head_count} animais" if m.head_count != 1 else (tag_label(m.animals[0]) if m.animals else "1 animal"))
        by = names.get(m.created_by_user_id, "")
        if today and m.move_date == today:
            day = f"Hoje · {fmt_day(m.move_date, False)}"
        elif today and (today - m.move_date).days == 1:
            day = f"Ontem · {fmt_day(m.move_date, False)}"
        else:
            day = fmt_day(m.move_date, False)
        rows.append({"id": m.id, "date": fmt_day(m.move_date, False), "date_full": fmt_day(m.move_date), "kind": m.kind, "label": label,
                     "tone": tone, "who": who, "heads": m.head_count, "detail": detail, "by": by, "by_initials": _initials(by),
                     "group": MOVE_GROUPS.get(m.kind, "mudanca"), "icon": MOVE_ICONS.get(m.kind, "swap"), "day": day})
    return rows


def summary(db: Session, farm: Farm, today: date) -> dict:
    animals = _active(db, farm)
    counts = _cat_counts(animals, today)
    month_start = today.replace(day=1)
    month = dict(
        db.query(LivestockMovement.kind, func.coalesce(func.sum(LivestockMovement.head_count), 0))
        .filter(LivestockMovement.farm_id == farm.id, LivestockMovement.move_date >= month_start)
        .group_by(LivestockMovement.kind).all()
    )
    pastures = pasture_rows(db, farm, today, animals)
    area = sum(p["area"] for p in pastures)
    kg = _kg(db, animals)
    total_ua = sum(ua_of(a, today, kg) for a in animals if a.pasture_id)
    occupied_area = sum(p["area"] for p in pastures if p["heads"])
    births, deaths = int(month.get("nascimento", 0)), int(month.get("morte", 0))
    entries = int(month.get("entrada", 0))
    exits = int(month.get("transferencia", 0))
    top = max(counts.values(), default=0) or 1
    return {
        "heads": len(animals), "heads_text": fmt_int(len(animals)),
        "month_text": f"{births} nascimento{'s' if births != 1 else ''}, {deaths} morte{'s' if deaths != 1 else ''}"
                      + (f", {entries} entrada{'s' if entries != 1 else ''}" if entries else "") + (f", {exits} saída{'s' if exits != 1 else ''}" if exits else ""),
        "births": births, "deaths": deaths,
        "area_text": f"{fmt_num(area)} ha" if area else "—", "pasture_count": len(pastures),
        "resting": sum(1 for p in pastures if not p["heads"]),
        "rate_text": _rate_text(_rate(total_ua, occupied_area)) if occupied_area else "—",
        "over": [p["name"] for p in pastures if p["over"]],
        "untagged": sum(1 for a in animals if not a.tag),
        "lots": len(_lots(db, farm)),
        "categories": [{"key": k, "label": CATEGORY_PLURAL[k], "count": counts[k], "count_text": fmt_int(counts[k]),
                        "pct": round(counts[k] / top * 100)} for k in CATEGORY_KEYS],
        "pastures": sorted(pastures, key=lambda p: (not p["over"], not p["heads"], p["name"].lower())),
        "movements": movement_rows(db, farm, 6),
    }


def balance(db: Session, farm: Farm, today: date, month_start: date | None = None) -> list[dict]:
    """Saldo do mês por categoria: início, entradas, saídas e fim do mês (no mês corrente, hoje).

    O fim de um mês passado sai do rebanho de hoje desfazendo as entradas e saídas depois dele.
    A categoria é a de hoje (muda com a idade, e isso não é entrada nem saída)."""
    month_start = month_start or today.replace(day=1)
    end = _month_end(month_start)
    animals = _active(db, farm)
    now_counts = _cat_counts(animals, today)
    ins: Counter = Counter()
    outs: Counter = Counter()
    later: Counter = Counter()
    moves = db.query(LivestockMovement).filter(LivestockMovement.farm_id == farm.id, LivestockMovement.move_date >= month_start,
                                               LivestockMovement.kind.in_(("nascimento", "entrada", "morte", "transferencia", "venda"))).all()
    for m in moves:
        entering = m.kind in ("nascimento", "entrada")
        for a in m.animals:
            key = category(a, today)
            if m.move_date >= end:
                later[key] += -1 if entering else 1
            elif entering:
                ins[key] += 1
            else:
                outs[key] += 1
    rows = []
    for key in CATEGORY_KEYS:
        final = now_counts[key] + later[key]
        rows.append({"key": key, "label": CATEGORY_PLURAL[key], "start": final - ins[key] + outs[key], "ins": ins[key], "outs": outs[key], "now": final})
    top = max([r["now"] for r in rows] + [1])
    for r in rows:
        r["bar"] = round(r["now"] * 100 / top)
    rows.append({"label": "Total", "start": sum(r["start"] for r in rows), "ins": sum(ins.values()), "outs": sum(outs.values()),
                 "now": sum(r["now"] for r in rows), "total": True})
    return rows


def animal_row(a: LivestockAnimal, today: date, lots: dict, pastures: dict) -> dict:
    key = category(a, today)
    return {
        "id": a.id, "tag": a.tag or "", "tag_text": tag_label(a), "sisbov": a.sisbov or "", "sex": a.sex,
        "cat": key, "cat_label": category_label(a, key), "breed": a.breed or "—", "age": age_label(a, today),
        "months": age_months(a.birth_date, today), "lot_id": a.lot_id, "lot": lots.get(a.lot_id, "—"),
        "pasture_id": a.pasture_id, "pasture": pastures.get(a.pasture_id, "—"),
    }


def herd_state(db: Session, farm: Farm, today: date, month: date | None = None) -> dict:
    animals = _active(db, farm)
    lots = _lots(db, farm)
    pastures = _pastures(db, farm)
    lot_names = {lot.id: lot.name for lot in lots}
    pasture_names = {p.id: p.name for p in pastures}
    heads_by_lot = Counter(a.lot_id for a in animals)
    cats_by_lot: dict[int, Counter] = defaultdict(Counter)
    for a in animals:
        cats_by_lot[a.lot_id][category(a, today)] += 1
    others = [f for f in livestock.livestock_farms(db, farm.organization_id) if f.id != farm.id]
    rows = sorted((animal_row(a, today, lot_names, pasture_names) for a in animals), key=lambda r: (r["tag"] == "", r["tag"].zfill(12)))
    lot_rows = []
    for lot in lots:
        mix = cats_by_lot.get(lot.id, Counter())
        lot_rows.append({
            "id": lot.id, "name": lot.name, "description": lot.description or "", "heads": heads_by_lot.get(lot.id, 0),
            "pasture_id": lot.pasture_id, "pasture": pasture_names.get(lot.pasture_id, "Sem pasto"),
            "since": fmt_day(lot.pasture_since) if lot.pasture_since else "—",
            "mix": ", ".join(f"{n} {CATEGORY_PLURAL[k].lower()}" for k, n in mix.most_common() if n) or "Sem animais",
        })
    counts = _cat_counts(animals, today)
    return {
        "farm": {"id": farm.id, "name": farm.name},
        "animals": rows,
        "lots": lot_rows,
        "loose": heads_by_lot.get(None, 0),
        "pastures": [{"id": p.id, "name": p.name} for p in pastures],
        "farms": [{"id": f.id, "name": f.name} for f in others],
        "categories": [{"key": k, "label": CATEGORY_PLURAL[k], "count": counts[k]} for k in CATEGORY_KEYS],
        "causes": list(DEATH_CAUSES),
        **month_movements(db, farm, today, month),
        "today": today.isoformat(),
    }


def month_movements(db: Session, farm: Farm, today: date, month: date | None = None) -> dict:
    """Aba Movimentações e saldo: movimentos do mês (por dia), contagem por grupo e o saldo."""
    start = month or today.replace(day=1)
    end = _month_end(start)
    moves = movement_rows(db, farm, 500, since=start, until=end, today=today)
    current = start == today.replace(day=1)
    prev = date(start.year - (start.month == 1), (start.month - 2) % 12 + 1, 1)
    groups = Counter(m["group"] for m in moves)
    return {
        "movements": moves,
        "balance": balance(db, farm, today, start),
        "month": start.strftime("%m/%Y"),
        "month_label": f"{MONTHS[start.month - 1].capitalize()} de {start.year}",
        "month_prev": prev.strftime("%Y-%m"),
        "month_next": None if current else end.strftime("%Y-%m"),
        "month_current": current,
        "balance_day": fmt_day(today, False) if current else fmt_day(date.fromordinal(end.toordinal() - 1), False),
        "group_counts": {"todos": len(moves), "entrada": groups["entrada"], "saida": groups["saida"], "mudanca": groups["mudanca"]},
    }


def animal_detail(db: Session, farm: Farm, animal_id: int, today: date) -> dict:
    a = db.get(LivestockAnimal, animal_id)
    if a is None or a.organization_id != farm.organization_id:
        raise HerdError("Animal não encontrado.")
    key = category(a, today)
    mother = db.get(LivestockAnimal, a.mother_id) if a.mother_id else None
    children = db.query(LivestockAnimal).filter(LivestockAnimal.mother_id == a.id).order_by(LivestockAnimal.birth_date.desc()).all()
    last_child = children[0] if children else None
    return {
        "id": a.id, "tag": a.tag or "", "tag_text": tag_label(a), "title": f"Brinco {a.tag}" if a.tag else "Animal sem brinco",
        "sisbov": a.sisbov or "", "sex": a.sex, "sex_label": SEXES[a.sex], "cat": key, "cat_label": category_label(a, key),
        "breed": a.breed or "", "age": age_label(a, today), "birth": fmt_day(a.birth_date) + (" (aproximada)" if a.birth_estimated else "") if a.birth_date else "Não informado",
        "birth_iso": a.birth_date.isoformat() if a.birth_date else "", "birth_estimated": a.birth_estimated,
        "category_hint": a.category_hint or "", "category_fixed": a.category_fixed, "is_breeder": a.is_breeder, "has_calved": a.has_calved,
        "marks": a.marks or "", "father": a.father or "", "notes": a.notes or "",
        "origin": ORIGINS.get(a.origin, a.origin), "status": a.status, "status_label": STATUS_LABELS.get(a.status, a.status),
        "exit": f"{fmt_day(a.exit_date)} · {a.exit_cause}" if a.exit_date else "",
        "lot_id": a.lot_id, "lot": a.lot.name if a.lot else "Sem lote", "pasture_id": a.pasture_id,
        "pasture": a.pasture.name if a.pasture else "Sem pasto", "farm_id": a.farm_id, "here": a.farm_id == farm.id,
        "mother": {"id": mother.id, "tag": tag_label(mother), "cat_label": category_label(mother, category(mother, today)), "note": STATUS_LABELS.get(mother.status, "") if mother.status != "ativo" else (mother.lot.name if mother.lot else "")} if mother else None,
        "mother_tag": a.mother_tag or "",
        "children": [{"id": c.id, "tag": tag_label(c), "sex": c.sex, "cat_label": category_label(c, category(c, today)), "note": age_label(c, today) if c.status == "ativo" else STATUS_LABELS.get(c.status, "")} for c in children],
        "children_text": f"{len(children)}" if children else "0",
        "last_child": f"último: {tag_label(last_child)} ({SEXES[last_child.sex].lower()}, {age_label(last_child, today)})" if last_child else ("sem filhos registrados" if a.sex == "F" else "—"),
        "timeline": movement_rows(db, farm, 60, animal_id=a.id) if a.farm_id == farm.id else [],
    }
