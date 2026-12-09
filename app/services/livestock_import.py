"""Entrada de animais por planilha (Excel ou CSV): ler, apontar o que precisa ser resolvido e gravar.

Uma linha por animal. Só o brinco ou o lote são obrigatórios; o resto ajuda. Nada é gravado na
leitura: o produtor resolve as linhas com problema na tela e confirma.
"""

from __future__ import annotations

import csv
import difflib
import io
import unicodedata
from datetime import date, datetime

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.farm import Farm
from app.models.livestock import LivestockAnimal, LivestockLot, LivestockPasture
from app.services import livestock_herd as herd
from app.services.livestock_herd import HerdError

MAX_ROWS = 5000
COLUMNS = (
    ("tag", "Brinco", ("brinco", "numero", "n", "nº", "identificacao", "id", "animal")),
    ("sex", "Sexo", ("sexo",)),
    ("birth", "Nascimento", ("nascimento", "data de nascimento", "nasc", "ano", "ano de nascimento")),
    ("category", "Categoria", ("categoria", "cat")),
    ("breed", "Raça", ("raca", "raça")),
    ("lot", "Lote", ("lote",)),
    ("pasture", "Pasto", ("pasto", "piquete", "invernada")),
    ("mother", "Mãe", ("mae", "mãe", "brinco da mae")),
    ("sisbov", "SISBOV", ("sisbov", "pnib", "sisbov/pnib")),
)
CATEGORY_WORDS = {
    "vaca": "vaca", "vacas": "vaca", "novilha": "novilha", "novilhas": "novilha", "garrote": "garrote", "garrotes": "garrote",
    "boi": "boi", "bois": "boi", "touro": "touro", "touros": "touro", "bezerro": "bezerro", "bezerra": "bezerro", "bezerros": "bezerro",
}
TEMPLATE_ROWS = (
    ("0482", "F", "12/09/2020", "", "Nelore", "Matrizes A", "Maternidade", "0107", ""),
    ("1188", "M", "08/2025", "", "Angus x Nelore", "Recria 1", "Pasto do Córrego", "", ""),
    ("", "M", "2024", "garrote", "Nelore", "Engorda 2", "Retiro", "", ""),
)


def _norm(text) -> str:
    raw = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(raw.replace("_", " ").split())


def template_csv() -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, delimiter=";")
    writer.writerow([label for _, label, _ in COLUMNS])
    writer.writerows(TEMPLATE_ROWS)
    return "﻿" + buf.getvalue()


def _read_table(filename: str, content: bytes) -> list[list]:
    name = (filename or "").lower()
    if name.endswith((".xlsx", ".xlsm")):
        try:
            from openpyxl import load_workbook
            wb = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
        except Exception:
            raise HerdError("Não foi possível abrir a planilha. Salve como Excel (.xlsx) ou CSV e envie de novo.") from None
        ws = wb.worksheets[0]
        return [list(row) for row in ws.iter_rows(values_only=True)]
    if name.endswith((".csv", ".txt")):
        text = None
        for enc in ("utf-8-sig", "latin-1"):
            try:
                text = content.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        sample = (text or "")[:2000]
        delim = ";" if sample.count(";") >= sample.count(",") else ","
        return [row for row in csv.reader(io.StringIO(text or ""), delimiter=delim)]
    raise HerdError("Envie a planilha em Excel (.xlsx) ou CSV.")


def _header_map(header: list) -> dict[str, int]:
    found: dict[str, int] = {}
    for idx, cell in enumerate(header):
        key = _norm(cell)
        for code, label, aliases in COLUMNS:
            if code not in found and (key == _norm(label) or key in {_norm(a) for a in aliases}):
                found[code] = idx
    return found


def _cell(value) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, (datetime, date)):
        return value.strftime("%d/%m/%Y")
    return " ".join(str(value).split())


def _birth(raw: str, today: date) -> tuple[str | None, bool, str | None]:
    """(data ISO, aproximada?, erro). Aceita 12/09/2020, 2020-09-12, 09/2020 e 2020."""
    if not raw:
        return None, False, None
    text = raw.strip()
    try:
        if text.isdigit() and len(text) == 4:
            d = date(int(text), 7, 1)
            approx = True
        elif text.count("/") == 1:
            m, y = text.split("/")
            d = date(int(y), int(m), 15)
            approx = True
        elif "/" in text:
            dd, mm, yy = text.split("/")
            yy = int(yy) + (2000 if len(yy) == 2 else 0)
            d = date(int(yy), int(mm), int(dd))
            approx = False
        else:
            d = date.fromisoformat(text[:10])
            approx = False
    except (TypeError, ValueError):
        return None, False, "Data de nascimento não entendida"
    if d > today:
        return None, False, "Nascimento depois de hoje"
    if d.year < today.year - 30:
        return None, False, "Nascimento muito antigo"
    return d.isoformat(), approx, None


def _closest(name: str, options: dict[str, int]) -> int | None:
    if not name:
        return None
    key = _norm(name)
    if key in options:
        return options[key]
    match = difflib.get_close_matches(key, list(options), n=1, cutoff=0.75)
    return options[match[0]] if match else None


def read(db: Session, farm: Farm, filename: str, content: bytes, today: date) -> dict:
    table = [row for row in _read_table(filename, content) if any(_cell(c) for c in row)]
    if len(table) < 2:
        raise HerdError("A planilha está vazia. Use uma linha de títulos e uma linha por animal.")
    cols = _header_map(table[0])
    if "tag" not in cols and "lot" not in cols:
        raise HerdError("Não achei as colunas Brinco ou Lote. Baixe a planilha modelo e copie os dados para ela.")
    body = table[1:]
    if len(body) > MAX_ROWS:
        raise HerdError(f"A planilha tem {len(body)} linhas. Envie no máximo {MAX_ROWS} de cada vez.")
    pastures = db.query(LivestockPasture).filter(LivestockPasture.farm_id == farm.id, LivestockPasture.is_active.is_(True)).all()
    lots = db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id, LivestockLot.is_active.is_(True)).all()
    pasture_keys = {_norm(p.name): p.id for p in pastures}
    lot_keys = {_norm(lot.name): lot.id for lot in lots}
    existing = {
        tag: aid for tag, aid in db.query(LivestockAnimal.tag, LivestockAnimal.id)
        .filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.tag.isnot(None)).all()
    }
    seen: dict[str, int] = {}
    rows = []
    for number, raw in enumerate(body, start=2):
        get = lambda code: _cell(raw[cols[code]]) if code in cols and cols[code] < len(raw) else ""  # noqa: E731
        tag = get("tag")[:30]
        sex_raw = _norm(get("sex"))
        sex = "F" if sex_raw[:1] in ("f",) else "M" if sex_raw[:1] in ("m",) else ""
        cat = CATEGORY_WORDS.get(_norm(get("category")), "")
        if not sex and cat in ("vaca", "novilha"):
            sex = "F"
        if not sex and cat in ("garrote", "boi", "touro"):
            sex = "M"
        birth, approx, birth_error = _birth(get("birth"), today)
        lot_name, pasture_name = get("lot")[:80], get("pasture")[:120]
        lot_id = lot_keys.get(_norm(lot_name)) if lot_name else None
        pasture_id = pasture_keys.get(_norm(pasture_name)) if pasture_name else None
        issues = []
        if tag and tag in existing:
            issues.append({"code": "tag_exists", "text": "Brinco já existe", "animal_id": existing[tag]})
        elif tag and tag in seen:
            issues.append({"code": "tag_twice", "text": f"Brinco repetido na linha {seen[tag]}"})
        if tag:
            seen.setdefault(tag, number)
        if not sex:
            issues.append({"code": "sex", "text": "Sexo vazio"})
        if birth_error:
            issues.append({"code": "birth", "text": birth_error})
        elif not birth and not cat:
            issues.append({"code": "category", "text": "Sem nascimento nem categoria"})
        suggestion = None
        if pasture_name and not pasture_id:
            suggestion = _closest(pasture_name, pasture_keys)
            issues.append({"code": "pasture", "text": "Pasto não encontrado"})
        if not tag and not lot_name:
            issues.append({"code": "empty", "text": "Sem brinco e sem lote"})
        rows.append({
            "line": number, "tag": tag, "sex": sex, "birth": birth, "birth_text": get("birth"), "approx": approx,
            "category": cat, "breed": get("breed")[:60], "lot_name": lot_name, "lot_id": lot_id, "new_lot": bool(lot_name and not lot_id),
            "pasture_name": pasture_name, "pasture_id": pasture_id, "pasture_suggestion": suggestion,
            "mother": get("mother")[:30], "sisbov": get("sisbov")[:30], "issues": issues,
            "skip": any(i["code"] in ("tag_exists", "tag_twice", "empty") for i in issues),
        })
    new_lots = sorted({r["lot_name"] for r in rows if r["new_lot"]})
    return {
        "filename": filename, "rows": rows, "total": len(rows),
        "ready": sum(1 for r in rows if not r["issues"]), "pending": sum(1 for r in rows if r["issues"]),
        "new_lots": new_lots, "columns": [label for code, label, _ in COLUMNS if code in cols],
        "missing_columns": [label for code, label, _ in COLUMNS if code not in cols],
        "pastures": [{"id": p.id, "name": p.name} for p in sorted(pastures, key=lambda p: p.name)],
        "lots": [{"id": lot.id, "name": lot.name} for lot in sorted(lots, key=lambda lot: lot.name)],
    }


def _validate(row: dict) -> str | None:
    if row.get("skip"):
        return None
    if row.get("sex") not in ("F", "M"):
        return f"Linha {row.get('line')}: escolha o sexo."
    if not row.get("birth") and row.get("category") not in herd.UA:
        return f"Linha {row.get('line')}: informe o nascimento ou a categoria."
    if row.get("pasture_name") and not row.get("pasture_id") and not row.get("pasture_none"):
        return f"Linha {row.get('line')}: escolha o pasto ou deixe sem pasto."
    return None


def confirm(db: Session, farm: Farm, payload: dict, user_id: int | None, today: date, *, apply: bool) -> dict:
    rows = [r for r in (payload.get("rows") or []) if isinstance(r, dict)]
    if not rows:
        raise HerdError("Envie a planilha de novo: não há linhas para conferir.")
    if len(rows) > MAX_ROWS:
        raise HerdError(f"Envie no máximo {MAX_ROWS} animais de cada vez.")
    for row in rows:
        problem = _validate(row)
        if problem:
            raise HerdError(problem)
    origin = payload.get("origin") if payload.get("origin") in ("existente", "comprado") else "existente"
    day = herd.parse_day(payload.get("date") or today)
    if day > today:
        raise HerdError("A data da entrada não pode ser depois de hoje.")
    keep = [r for r in rows if not r.get("skip")]
    if not keep:
        raise HerdError("Todas as linhas foram puladas. Não há animais para entrar.")
    tags = [str(r.get("tag") or "").strip() for r in keep if r.get("tag")]
    if len(tags) != len(set(tags)):
        raise HerdError("Há brincos repetidos entre as linhas que vão entrar. Pule as repetidas.")
    clash = db.query(LivestockAnimal.tag).filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.tag.in_(tags)).first() if tags else None
    if clash:
        raise HerdError(f"O brinco {clash[0]} já está no rebanho. Leia a planilha de novo.")

    # impacto: categorias e pastos antes → depois
    pastures = {p.id: p for p in db.query(LivestockPasture).filter(LivestockPasture.farm_id == farm.id).all()}
    lots = {lot.id: lot for lot in db.query(LivestockLot).filter(LivestockLot.farm_id == farm.id, LivestockLot.is_active.is_(True)).all()}
    lots_by_name = {_norm(lot.name): lot for lot in lots.values()}
    drafts = []
    for r in keep:
        lot = lots.get(herd._opt_id(r.get("lot_id"))) or lots_by_name.get(_norm(r.get("lot_name")))
        pasture_id = herd._opt_id(r.get("pasture_id"))
        if pasture_id not in pastures:
            pasture_id = None
        if not pasture_id and lot and lot.pasture_id and not r.get("pasture_none"):
            pasture_id = lot.pasture_id
        a = LivestockAnimal(
            organization_id=farm.organization_id, farm_id=farm.id, tag=(str(r.get("tag") or "").strip() or None),
            sisbov=r.get("sisbov") or None, sex=r["sex"],
            birth_date=date.fromisoformat(r["birth"]) if r.get("birth") else None, birth_estimated=bool(r.get("approx")),
            category_hint=r.get("category") if not r.get("birth") else None, breed=r.get("breed") or None,
            pasture_id=pasture_id, mother_tag=r.get("mother") or None, origin=origin, status="ativo",
            has_calved=r.get("category") == "vaca", is_breeder=r.get("category") == "touro",
        )
        drafts.append((a, lot, (r.get("lot_name") or "").strip()))
    animals = herd._active(db, farm)
    before = herd._cat_counts(animals, today)
    added = herd._cat_counts([a for a, _, _ in drafts], today)
    lines = [{"label": herd.CATEGORY_PLURAL[k], "value": f"{herd.fmt_int(before[k])} → {herd.fmt_int(before[k] + added[k])}"} for k in herd.CATEGORY_KEYS if added[k]]
    lines.append({"label": "Total do rebanho", "value": f"{herd.fmt_int(len(animals))} → {herd.fmt_int(len(animals) + len(drafts))}"})
    load = herd._load(animals, today)
    warnings = []
    extra_ua: dict[int, float] = {}
    for a, _, _ in drafts:
        if a.pasture_id:
            extra_ua[a.pasture_id] = extra_ua.get(a.pasture_id, 0) + herd.UA[herd.category(a, today)]
    for pid, ua in sorted(extra_ua.items(), key=lambda kv: pastures[kv[0]].name):
        p = pastures[pid]
        b = herd._rate(load[pid]["ua"], p.area_ha)
        after = herd._rate(load[pid]["ua"] + ua, p.area_ha)
        lines.append({"label": p.name, "value": f"{herd._rate_text(b or 0)} → {herd._rate_text(after)}"})
        cap = float(p.capacity_ua_ha or 0)
        if cap and after and after > cap + 1e-9:
            warnings.append(f"O {p.name} passa da capacidade ({herd.fmt_num(cap)} UA/ha).")
    new_lot_names = sorted({name for _, lot, name in drafts if name and not lot})
    if new_lot_names:
        lines.append({"label": "Lotes novos", "value": ", ".join(new_lot_names)})
    skipped = len(rows) - len(keep)
    if not apply:
        return {"lines": lines, "warnings": warnings, "count": len(drafts), "skipped": skipped}

    created_lots: dict[str, LivestockLot] = {}
    for name in new_lot_names:
        first_pasture = next((a.pasture_id for a, lot, n in drafts if n == name and a.pasture_id), None)
        created_lots[_norm(name)] = herd.save_lot(db, farm, {"name": name, "pasture_id": first_pasture}, day)
    now = herd._now()
    by_tag: dict[str, LivestockAnimal] = {}
    for a, lot, name in drafts:
        a.lot_id = (lot or created_lots.get(_norm(name))).id if (lot or name) else None
        a.created_at = a.updated_at = now
        db.add(a)
        if a.tag:
            by_tag[a.tag] = a
    db.flush()
    mothers = {
        tag: aid for tag, aid in db.query(LivestockAnimal.tag, LivestockAnimal.id)
        .filter(LivestockAnimal.farm_id == farm.id, LivestockAnimal.status == "ativo", LivestockAnimal.sex == "F", LivestockAnimal.tag.isnot(None)).all()
    }
    for a, _, _ in drafts:
        if a.mother_tag and a.mother_tag in mothers and mothers[a.mother_tag] != a.id:
            a.mother_id, a.mother_tag = mothers[a.mother_tag], None
    lot_ids = {a.lot_id for a, _, _ in drafts}
    herd._record(db, farm, "entrada", day, [a for a, _, _ in drafts], user_id,
                 to_lot_id=next(iter(lot_ids)) if len(lot_ids) == 1 else None,
                 details=f"Planilha {str(payload.get('filename') or '')[:120]}".strip() + (" · comprados" if origin == "comprado" else ""))
    count = len(drafts)
    return {"message": f"{count} {'animal entrou' if count == 1 else 'animais entraram'} no rebanho.", "count": count}
