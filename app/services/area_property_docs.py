"""Documentos do imóvel no SiSGeo, com versões e linha do tempo.

Cada documento (CCIR, certidão do ITR, inteiro teor de cada matrícula, recibo e demonstrativo do CAR, ART,
georreferenciamento) tem uma versão atual, guardada também em `AreaPropertyDocument` para quem já lia dali.
Trocar guarda a anterior como versão; tirar da ficha guarda no histórico; só um administrador apaga o arquivo
de vez, e mesmo assim fica o registro na linha do tempo. O que o leitor de PDF acha só preenche campos:
quem confere e guarda é a pessoa.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session, undefer

from app.models.area_record import AreaProperty, AreaPropertyDocEvent, AreaPropertyDocument, AreaPropertyDocVersion
from app.services.area_records import MAX_PROPERTY_DOC_PDF_BYTES, AreaRecordError, _org, digits, get_property
from app.services.document_reader import read_document

PRAZO_MATRICULA_DIAS = 60  # prazo que os bancos costumam aceitar para a certidão de inteiro teor
FIXOS = {
    "ccir": "CCIR",
    "cnd_itr": "Certidão do ITR",
    "car_recibo": "Recibo do CAR",
    "car_demonstrativo": "Demonstrativo do CAR",
    "art": "ART",
    "geo": "Georreferenciamento (SIGEF)",
}
OPCIONAIS = {"art", "geo"}
DISPENSAVEIS = {"ccir", "cnd_itr", "car_recibo", "car_demonstrativo"}  # "não se aplica a este imóvel", com motivo
OUTROS = {  # o que a pessoa adiciona por conta própria (fica em "Outros documentos")
    "escritura": "Escritura", "contrato": "Contrato", "licenca": "Licença ambiental", "outorga": "Outorga de água", "mapa": "Mapa ou planta",
    "outro": "Outro documento",
}
CAMPOS = {  # o que se confere de cada documento, na ordem da tela
    "matricula": [("number", "Matrícula"), ("issued_on", "Data da certidão"), ("registro", "Último registro"), ("area_ha", "Área na matrícula (ha)"), ("office", "Cartório")],
    "car_recibo": [("number", "Número do CAR"), ("issued_on", "Data do cadastro"), ("area_ha", "Área do imóvel (ha)"), ("rl_ha", "Reserva legal (ha)"), ("app_ha", "APP (ha)")],
    "car_demonstrativo": [("number", "Número do CAR"), ("issued_on", "Data da consulta"), ("situacao", "Situação"), ("area_ha", "Área do imóvel (ha)"), ("rl_ha", "Reserva legal (ha)")],
    "ccir": [("number", "Código do imóvel"), ("year", "Exercício")],
    "cnd_itr": [("number", "Código de controle"), ("valid_until", "Válida até")],
    "art": [("number", "Número da ART"), ("issued_on", "Data")],
    "geo": [("number", "Código da certificação"), ("issued_on", "Data")],
    "outro": [("nome", "Nome"), ("tipo", "Tipo"), ("anexo", "Vai nos laudos")],
}
EVENTO = {"enviado": "Versão {v} enviada", "trocado": "Versão {v} entrou no lugar da versão {a}", "lido": "Versão {v} lida e conferida", "laudo": "Usada no laudo {laudo}",
          "retirado": "Versão {v} tirada da ficha", "voltou": "Versão {v} voltou a ser a atual", "apagado": "Arquivo da versão {v} apagado de vez",
          "prazo": "A versão {v} passou de {dias} dias", "dispensado": "Marcado como “não se aplica”", "pedido": "Voltou a ser pedido",
          "nao_e": "Matrícula tirada do imóvel (não é deste imóvel)"}
MOTIVOS = {"outra_pessoa": "Documento de outra pessoa", "errado": "Arquivo errado ou ilegível", "outro": "Outro motivo"}


# --------------------------------------------------------------------------- nomes e tipos

def base(kind: str) -> str:
    return "matricula" if kind.startswith("matricula:") else "outro" if kind.startswith("outro:") else kind


def label(kind: str, fields: dict | None = None) -> str:
    if kind.startswith("outro:"):
        return str((fields or {}).get("nome") or "") or "Outro documento"
    if kind.startswith("matricula:"):
        num = kind.split(":", 1)[1]
        return f"Inteiro teor · matrícula {fmt_matricula(num)}"
    return FIXOS.get(kind, "Documento")


def fmt_matricula(num: str) -> str:
    d = digits(num)
    return f"{int(d):,}".replace(",", ".") if d else num


def check_kind(kind: str) -> str:
    kind = str(kind or "").strip()
    if kind in FIXOS:
        return kind
    if kind.startswith("matricula:") and 0 < len(digits(kind)) <= 20 and kind == f"matricula:{digits(kind)}":
        return kind
    if re.fullmatch(r"outro:\d{1,6}", kind):
        return kind
    raise AreaRecordError("Escolha qual documento é este.")


def matriculas(prop: AreaProperty) -> list[str]:
    """As matrículas do imóvel: a do cadastro e as das parcelas, sem repetir."""
    found: list[str] = []
    for raw in [prop.registration or ""] + [str((p or {}).get("registration") or "") for p in (prop.parcels or [])]:
        for part in re.split(r"[;,/]|\se\s", raw):
            d = digits(part)
            if d and d not in found:
                found.append(d)
    return found


def _org_q(db: Session, model, org: int | None):
    q = db.query(model)
    return q.filter(model.organization_id.is_(None) if org is None else model.organization_id == org)


def _prop(db: Session, scope: Any, property_id: Any) -> AreaProperty:
    prop = get_property(db, scope, property_id)
    if prop is None:
        raise AreaRecordError("Imóvel não encontrado. Atualize a página.")
    return prop


def _pages(pdf: bytes) -> int:
    try:
        import pypdfium2 as pdfium

        doc = pdfium.PdfDocument(pdf)
        try:
            return len(doc)
        finally:
            doc.close()
    except Exception:
        return 0


def _iso(value: Any) -> str:
    if isinstance(value, date):
        return value.isoformat()
    raw = str(value or "").strip()
    m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", raw)
    if m:
        try:
            return date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
        except ValueError:
            return ""
    return raw if re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw) else ""


def _br(iso: str) -> str:
    try:
        return datetime.strptime(iso, "%Y-%m-%d").strftime("%d/%m/%Y")
    except (TypeError, ValueError):
        return ""


def _when(dt: datetime | None) -> str:
    return dt.strftime("%d/%m/%Y %H:%M") if dt else ""


def _shown(kind: str, key: str, val: str) -> str:
    """Valor como aparece na tela: datas dd/mm/aaaa e o código do CCIR com a máscara."""
    if key in ("issued_on", "valid_until"):
        return _br(val)
    if key == "number" and base(kind) == "ccir":
        from app.services.area_records import fmt_ccir
        return fmt_ccir(val)
    return val


def clean_fields(kind: str, raw: dict | None) -> dict[str, str]:
    """Só os campos daquele documento, curtos; datas guardadas como aaaa-mm-dd."""
    raw = raw or {}
    out: dict[str, str] = {}
    for key, _ in CAMPOS.get(base(kind), []):
        val = str(raw.get(key) or "").strip()[:180]
        if key in ("issued_on", "valid_until"):
            val = _iso(val)
        if key == "number" and base(kind) == "ccir":
            val = re.sub(r"\D", "", val)  # CCIR só com os números; a pontuação é da tela
        if val:
            out[key] = val
    return out


def _reading_fields(reading) -> dict[str, str]:
    data = {"number": reading.number, "year": reading.year, "issued_on": _iso(reading.issued_on), "valid_until": _iso(reading.valid_until)}
    data.update({k: v for k, v in (reading.extra or {}).items() if v})
    return {k: v for k, v in data.items() if v}


# --------------------------------------------------------------------------- versões

def _versions(db: Session, org: int | None, property_id: int, kind: str) -> list[AreaPropertyDocVersion]:
    return (_org_q(db, AreaPropertyDocVersion, org)
            .filter(AreaPropertyDocVersion.property_id == property_id, AreaPropertyDocVersion.doc_kind == kind)
            .order_by(AreaPropertyDocVersion.version).all())


def _current_row(db: Session, org: int | None, property_id: int, kind: str) -> AreaPropertyDocument | None:
    return (_org_q(db, AreaPropertyDocument, org)
            .filter(AreaPropertyDocument.property_id == property_id, AreaPropertyDocument.doc_kind == kind).first())


def _event(db: Session, org: int | None, property_id: int, kind: str, version: int, ev: str, by: str = "", note: str = "", meta: dict | None = None,
           at: datetime | None = None) -> None:
    row = AreaPropertyDocEvent(organization_id=org, property_id=property_id, doc_kind=kind, version=version, kind=ev, by=(by or "")[:255],
                               note=(note or "")[:300], meta=meta or None)
    row.at = at or datetime.now().replace(microsecond=0)
    db.add(row)


def _legacy_fields(kind: str, row: AreaPropertyDocument) -> dict[str, str]:
    if kind == "ccir":
        return {k: v for k, v in {"number": row.doc_number, "year": row.year_ref}.items() if v}
    if kind == "cnd_itr":
        return {k: v for k, v in {"number": row.doc_number, "valid_until": _iso(row.year_ref)}.items() if v}
    return {"number": row.doc_number} if row.doc_number else {}


def _backfill(db: Session, org: int | None, property_id: int, kind: str) -> list[AreaPropertyDocVersion]:
    """Documento guardado antes das versões vira a versão 1, para a linha do tempo começar dele."""
    vers = _versions(db, org, property_id, kind)
    if vers:
        return vers
    row = (_org_q(db, AreaPropertyDocument, org).options(undefer(AreaPropertyDocument.pdf_bytes))
           .filter(AreaPropertyDocument.property_id == property_id, AreaPropertyDocument.doc_kind == kind).first())
    if row is None or not row.pdf_bytes:
        return []
    v = AreaPropertyDocVersion(organization_id=org, property_id=property_id, doc_kind=kind, version=1, status="atual", file_name=row.file_name,
                               size_bytes=row.size_bytes or len(row.pdf_bytes), pages=_pages(row.pdf_bytes), fields=_legacy_fields(kind, row) or None,
                               pdf_bytes=row.pdf_bytes, uploaded_by=row.uploaded_by or "")
    if row.uploaded_at:
        v.uploaded_at = row.uploaded_at
    db.add(v)
    _event(db, org, property_id, kind, 1, "enviado", row.uploaded_by or "", meta={"file": row.file_name}, at=row.uploaded_at)
    db.flush()
    return [v]


def record_version(db: Session, org: int | None, property_id: int, kind: str, *, pdf: bytes, file_name: str, by: str,
                   fields: dict[str, str] | None, read: bool) -> AreaPropertyDocVersion:
    """Guarda um PDF novo como versão: a atual vira "trocada" e tudo entra na linha do tempo. Não faz commit."""
    vers = _backfill(db, org, property_id, kind)
    now = datetime.now().replace(microsecond=0)
    atual = next((v for v in vers if v.status == "atual"), None)
    nxt = (max((v.version for v in vers), default=0)) + 1
    if atual is not None:
        atual.status = "trocada"
        atual.ended_at = now
    v = AreaPropertyDocVersion(organization_id=org, property_id=property_id, doc_kind=kind, version=nxt, status="atual", file_name=file_name[:200],
                               size_bytes=len(pdf), pages=_pages(pdf), fields=fields or None, pdf_bytes=pdf, uploaded_by=(by or "")[:255])
    v.uploaded_at = now
    db.add(v)
    meta = {"file": file_name[:200], "pages": v.pages}
    if atual is not None:
        _event(db, org, property_id, kind, nxt, "trocado", by, meta={**meta, "antes": atual.version}, at=now)
    else:
        _event(db, org, property_id, kind, nxt, "enviado", by, meta=meta, at=now)
    if read and fields:
        _event(db, org, property_id, kind, nxt, "lido", by, meta={"fields": fields}, at=now + timedelta(seconds=1))
    db.flush()
    return v


def _set_current(db: Session, org: int | None, property_id: int, kind: str, *, pdf: bytes, file_name: str, by: str, fields: dict[str, str]) -> None:
    row = _current_row(db, org, property_id, kind)
    number = fields.get("number", "")[:80]
    year_ref = (fields.get("year") or _br(fields.get("valid_until", "")) or _br(fields.get("issued_on", "")))[:20]
    if row is None:
        db.add(AreaPropertyDocument(organization_id=org, property_id=property_id, doc_kind=kind, file_name=file_name[:200], content_type="application/pdf",
                                    size_bytes=len(pdf), doc_number=number, year_ref=year_ref, pdf_bytes=pdf, uploaded_by=(by or "")[:255]))
    else:
        row.file_name, row.content_type, row.size_bytes = file_name[:200], "application/pdf", len(pdf)
        row.doc_number, row.year_ref, row.pdf_bytes, row.uploaded_by = number, year_ref, pdf, (by or "")[:255]


def _check_pdf(pdf: bytes) -> None:
    if not pdf:
        raise AreaRecordError("Escolha o arquivo PDF do documento.")
    if len(pdf) > MAX_PROPERTY_DOC_PDF_BYTES:
        raise AreaRecordError("O PDF passa de 10 MB. Envie um arquivo menor.")
    if not pdf.lstrip().startswith(b"%PDF"):
        raise AreaRecordError("Esse arquivo não é um PDF. Envie o documento em PDF.")


def _file_name(kind: str, prop: AreaProperty) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", base(kind).lower()).strip("_")
    extra = digits(kind) if kind.startswith("matricula:") else re.sub(r"[^A-Za-z0-9]+", "", prop.name or "")[:30]
    return f"{slug}_{extra or prop.id}.pdf"


# --------------------------------------------------------------------------- ler, guardar, tirar, voltar e apagar

def preview(db: Session, scope: Any, property_id: Any, pdf: bytes, kind: str = "") -> dict[str, Any]:
    """Lê o PDF sem guardar nada: que documento é, os campos para conferir e o que muda na ficha."""
    prop = _prop(db, scope, property_id)
    _check_pdf(pdf)
    reading = read_document(pdf, base(kind) if kind else None) if kind else read_document(pdf)
    if not reading and kind:
        reading = read_document(pdf)
    found = reading.kind if reading and reading.kind in set(FIXOS) | {"matricula"} else ""
    fields = _reading_fields(reading) if found else {}
    if found == "matricula":
        num = digits(fields.get("number", "")) or (digits(kind) if kind.startswith("matricula:") else "")
        found = f"matricula:{num}" if num else ""
    final = kind or found
    out = {"kind": final, "label": label(final) if final else "", "read": bool(found), "fields": [], "changes": [], "options": options(prop)}
    if not final:
        return out
    org = _org(scope)
    atual = next((v for v in _versions(db, org, prop.id, final) if v.status == "atual"), None)
    before = (atual.fields or {}) if atual is not None else {}
    for key, name in CAMPOS.get(base(final), []):
        val = fields.get(key, "")
        shown = _shown(final, key, val)
        out["fields"].append({"key": key, "label": name, "value": shown})
        old = before.get(key, "")
        if atual is not None and val and old != val:
            out["changes"].append({"label": name, "before": _shown(final, key, old), "after": shown})
    if atual is not None:
        out["replaces"] = atual.version
    if base(final) == "matricula" and fields.get("issued_on"):
        out["valid_hint"] = _br((date.fromisoformat(fields["issued_on"]) + timedelta(days=PRAZO_MATRICULA_DIAS)).isoformat())
    return out


def options(prop: AreaProperty) -> list[dict[str, str]]:
    """Os documentos que a pessoa pode escolher quando o SiSGeo não reconhece o PDF."""
    kinds = list(FIXOS) + [f"matricula:{m}" for m in matriculas(prop)]
    return [{"kind": k, "label": label(k)} for k in kinds]


def save(db: Session, scope: Any, property_id: Any, kind: str, pdf: bytes, *, by: str, fields: dict | None = None, read: bool = False,
         update_registry: bool = True) -> dict[str, Any]:
    """Guarda o PDF conferido. `update_registry=False` (o Digitalizar com a chave desligada) não mexe no cadastro do imóvel."""
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    _check_pdf(pdf)
    org = _org(scope)
    clean = clean_fields(kind, fields)
    name = _file_name(kind, prop)
    v = record_version(db, org, prop.id, kind, pdf=pdf, file_name=name, by=by, fields=clean, read=read)  # antes: a anterior vira versão
    _set_current(db, org, prop.id, kind, pdf=pdf, file_name=name, by=by, fields=clean)
    if base(kind) == "matricula" and update_registry:
        _registry_from_pdf(prop, pdf)
    db.commit()
    return {"kind": kind, "label": label(kind, clean), "version": v.version}


def _registry_from_pdf(prop: Any, pdf: bytes) -> None:
    """Certidão de inteiro teor guardada na ficha: livro, folha e data do registro entram no cadastro se estavam vazios.
    Só o texto do PDF, sem OCR nem IA (rápido e sem custo); a pessoa confere e corrige no cadastro."""
    from app.services import certidao_reader as cr
    from app.services.area_records import fill_registry_from_certidao

    try:
        pages = cr._pdf_pages(pdf)
        if sum(len(p) for p in pages) > 200:
            fill_registry_from_certidao(prop, cr.parse(pages))
    except Exception:  # leitura é ajuda: se falhar, o documento continua guardado
        pass


def _find_version(db: Session, org: int | None, property_id: int, kind: str, version: Any) -> AreaPropertyDocVersion:
    try:
        num = int(version)
    except (TypeError, ValueError):
        num = 0
    v = next((x for x in _backfill(db, org, property_id, kind) if x.version == num), None)
    if v is None:
        raise AreaRecordError("Não achei essa versão. Atualize a página.")
    return v


def retire(db: Session, scope: Any, property_id: Any, kind: str, *, by: str, reason: str = "") -> None:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    org = _org(scope)
    atual = next((v for v in _backfill(db, org, prop.id, kind) if v.status == "atual"), None)
    if atual is None:
        raise AreaRecordError("Esse documento já não está na ficha.")
    atual.status, atual.ended_at = "retirada", datetime.now().replace(microsecond=0)
    row = _current_row(db, org, prop.id, kind)
    if row is not None:
        db.delete(row)
    _event(db, org, prop.id, kind, atual.version, "retirado", by, note=reason)
    db.commit()


def restore(db: Session, scope: Any, property_id: Any, kind: str, version: Any, *, by: str) -> None:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    org = _org(scope)
    v = _find_version(db, org, prop.id, kind, version)
    if v.status == "atual":
        raise AreaRecordError("Essa já é a versão atual.")
    if v.status == "apagada":
        raise AreaRecordError("O arquivo dessa versão foi apagado e não volta mais.")
    now = datetime.now().replace(microsecond=0)
    for other in _versions(db, org, prop.id, kind):
        if other.status == "atual":
            other.status, other.ended_at = "trocada", now
    full = _org_q(db, AreaPropertyDocVersion, org).options(undefer(AreaPropertyDocVersion.pdf_bytes)).filter(AreaPropertyDocVersion.id == v.id).one()
    full.status, full.ended_at = "atual", None
    _set_current(db, org, prop.id, kind, pdf=full.pdf_bytes or b"", file_name=full.file_name, by=by, fields=full.fields or {})
    _event(db, org, prop.id, kind, v.version, "voltou", by, at=now)
    db.commit()


def purge(db: Session, scope: Any, property_id: Any, kind: str, version: Any, *, by: str, reason: str, is_admin: bool) -> None:
    """Apaga o arquivo de uma versão para sempre (só administrador). Fica o registro na linha do tempo."""
    if not is_admin:
        raise AreaRecordError("Só um administrador da conta pode apagar um arquivo de vez.")
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    org = _org(scope)
    v = _find_version(db, org, prop.id, kind, version)
    if v.status == "apagada":
        raise AreaRecordError("O arquivo dessa versão já foi apagado.")
    if v.status == "atual":
        row = _current_row(db, org, prop.id, kind)
        if row is not None:
            db.delete(row)
    v.status, v.pdf_bytes, v.ended_at = "apagada", None, v.ended_at or datetime.now().replace(microsecond=0)
    _event(db, org, prop.id, kind, v.version, "apagado", by, note=MOTIVOS.get(reason, reason)[:300])
    db.commit()


def pdf(db: Session, scope: Any, property_id: Any, kind: str, version: Any = None) -> tuple[bytes, str] | None:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    org = _org(scope)
    _backfill(db, org, prop.id, kind)
    q = _org_q(db, AreaPropertyDocVersion, org).options(undefer(AreaPropertyDocVersion.pdf_bytes)).filter(
        AreaPropertyDocVersion.property_id == prop.id, AreaPropertyDocVersion.doc_kind == kind)
    q = q.filter(AreaPropertyDocVersion.version == int(version)) if version not in (None, "") else q.filter(AreaPropertyDocVersion.status == "atual")
    v = q.first()
    if v is None or not v.pdf_bytes:
        return None
    return v.pdf_bytes, v.file_name or "documento.pdf"


def mark_used(db: Session, org: int | None, property_id: int, kind: str, version: int, *, laudo: str, by: str) -> None:
    """O laudo emitido levou esta versão (não faz commit)."""
    _event(db, org, property_id, kind, version, "laudo", by, meta={"laudo": laudo[:60]})


def current_pdfs(db: Session, scope: Any, property_id: Any, kinds: list[str]) -> list[tuple[str, int, bytes]]:
    """Os PDFs atuais pedidos, na ordem: (tipo, versão, bytes). Usado para anexar ao laudo."""
    prop = _prop(db, scope, property_id)
    org = _org(scope)
    out = []
    for kind in kinds:
        _backfill(db, org, prop.id, kind)
        v = (_org_q(db, AreaPropertyDocVersion, org).options(undefer(AreaPropertyDocVersion.pdf_bytes))
             .filter(AreaPropertyDocVersion.property_id == prop.id, AreaPropertyDocVersion.doc_kind == kind, AreaPropertyDocVersion.status == "atual").first())
        if v is not None and v.pdf_bytes:
            out.append((kind, v.version, v.pdf_bytes))
    return out


# --------------------------------------------------------------------------- não se aplica, matrícula de fora e outros documentos

def _dispensas(db: Session, org: int | None, property_id: int) -> dict[str, str]:
    """Documentos marcados como "não se aplica" (o último evento de cada um decide), com o motivo."""
    evs = (_org_q(db, AreaPropertyDocEvent, org).filter(AreaPropertyDocEvent.property_id == property_id, AreaPropertyDocEvent.kind.in_(("dispensado", "pedido")))
           .order_by(AreaPropertyDocEvent.at, AreaPropertyDocEvent.id).all())
    out: dict[str, str] = {}
    for e in evs:
        if e.kind == "dispensado":
            out[e.doc_kind] = e.note or ""
        else:
            out.pop(e.doc_kind, None)
    return out


def dispense(db: Session, scope: Any, property_id: Any, kind: str, *, by: str, reason: str = "") -> None:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    if kind not in DISPENSAVEIS:
        raise AreaRecordError("Esse documento não pode ser marcado como “não se aplica”.")
    _event(db, _org(scope), prop.id, kind, 0, "dispensado", by, note=reason)
    db.commit()


def ask_again(db: Session, scope: Any, property_id: Any, kind: str, *, by: str) -> None:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    _event(db, _org(scope), prop.id, kind, 0, "pedido", by)
    db.commit()


def not_this_property(db: Session, scope: Any, property_id: Any, kind: str, *, by: str) -> dict[str, Any]:
    """A matrícula não é deste imóvel: sai do cadastro (matrícula e parcelas) e deixa de ser pedida.
    Laudos já emitidos não mudam."""
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    if base(kind) != "matricula":
        raise AreaRecordError("Só uma matrícula pode ser tirada do imóvel.")
    org = _org(scope)
    num = digits(kind)
    if any(v.status == "atual" for v in _versions(db, org, prop.id, kind)):
        raise AreaRecordError("Essa matrícula tem certidão guardada. Tire a certidão da ficha antes.")
    if num not in matriculas(prop):
        raise AreaRecordError("Essa matrícula já não está no cadastro do imóvel. Atualize a página.")
    partes = [x.strip() for x in re.split(r"[;,/]|\se\s", prop.registration or "") if x.strip()]
    prop.registration = ", ".join(x for x in partes if digits(x) != num) or None
    rows = [dict(r) for r in (prop.parcels or []) if isinstance(r, dict) and digits(r.get("registration")) != num]
    prop.parcels = rows or None
    _event(db, org, prop.id, kind, 0, "nao_e", by)
    db.commit()
    return {"registration": prop.registration or "", "matriculas": [fmt_matricula(m) for m in matriculas(prop)]}


def as_pdf(data: bytes) -> bytes:
    """Foto (JPG, PNG) vira um PDF de uma página; PDF passa como está."""
    if data[:5] == b"%PDF-" or data.lstrip()[:4] == b"%PDF":
        return data
    import io

    from PIL import Image, ImageOps, UnidentifiedImageError

    try:
        img = ImageOps.exif_transpose(Image.open(io.BytesIO(data))).convert("RGB")
    except (UnidentifiedImageError, OSError):
        raise AreaRecordError("Envie o documento em PDF, JPG ou PNG.") from None
    buf = io.BytesIO()
    img.save(buf, "PDF", resolution=200)
    return buf.getvalue()


def add(db: Session, scope: Any, property_id: Any, data: bytes, *, tipo: str, nome: str = "", matricula: str = "", anexo: bool = True,
        by: str) -> dict[str, Any]:
    """Documento que a pessoa adiciona: outra matrícula (entra no cadastro do imóvel) ou um dos OUTROS, com o nome que ela der."""
    prop = _prop(db, scope, property_id)
    if not data:
        raise AreaRecordError("Escolha o arquivo do documento.")
    if len(data) > MAX_PROPERTY_DOC_PDF_BYTES:
        raise AreaRecordError("O arquivo passa de 10 MB. Envie um arquivo menor.")
    pdf_bytes = as_pdf(data)
    if tipo == "matricula":
        num = digits(matricula)
        if not num or len(num) > 20:
            raise AreaRecordError("Digite o número da matrícula.")
        if num not in matriculas(prop):
            rows = [dict(r) for r in (prop.parcels or []) if isinstance(r, dict)]
            rows.append({"name": "", "registration": fmt_matricula(num), "book": "", "sheet": "", "date": "", "office": prop.registry_office or ""})
            prop.parcels = rows
            if not prop.registration:
                prop.registration = fmt_matricula(num)
        return save(db, scope, prop.id, f"matricula:{num}", pdf_bytes, by=by, fields={"number": fmt_matricula(num)})
    if tipo not in OUTROS:
        raise AreaRecordError("Escolha que documento é.")
    nome = re.sub(r"\s+", " ", str(nome or "")).strip()[:80] or OUTROS[tipo]
    org = _org(scope)
    usados = (_org_q(db, AreaPropertyDocVersion, org).filter(AreaPropertyDocVersion.property_id == prop.id, AreaPropertyDocVersion.doc_kind.like("outro:%"))
              .with_entities(AreaPropertyDocVersion.doc_kind).distinct().all())
    n = max((int(digits(k)) for (k,) in usados if digits(k)), default=0) + 1
    return save(db, scope, prop.id, f"outro:{n}", pdf_bytes, by=by, fields={"nome": nome, "tipo": tipo, "anexo": "sim" if anexo else "não"})


# --------------------------------------------------------------------------- lista da ficha e linha do tempo

def _age(iso: str, today: date) -> int | None:
    try:
        return (today - date.fromisoformat(iso)).days
    except (TypeError, ValueError):
        return None


def _item(kind: str, v: AreaPropertyDocVersion | None, today: date) -> dict[str, Any]:
    item = {"kind": kind, "label": label(kind, v.fields if v else None), "version": v.version if v else 0, "status": "falta", "sub": "",
            "pages": v.pages if v else 0, "legacy": kind in ("ccir", "cnd_itr"), "grupo": "outros" if base(kind) == "outro" else "pedidos",
            "dispensavel": kind in DISPENSAVEIS, "anexo": True}
    if v is None:
        item["status"] = "opcional" if kind in OPCIONAIS else "falta"
        item["sub"] = {"car_demonstrativo": "Falta · baixe no site do CAR e envie aqui", "geo": "Opcional · certificação do Incra", "art": "Opcional · anotação de responsabilidade técnica"}.get(
            kind, "Falta · envie o PDF")
        return item
    f = v.fields or {}
    item["status"], item["sub"] = "ok", f"Guardado em {v.uploaded_at.strftime('%d/%m/%Y')}" if v.uploaded_at else "Guardado"
    if base(kind) == "matricula":
        age = _age(f.get("issued_on", ""), today)
        reg = f" · último registro {f['registro']}" if f.get("registro") else ""
        if age is not None:
            item["sub"] = f"Emitida há {age} {'dia' if age == 1 else 'dias'}{reg}"
            if age > PRAZO_MATRICULA_DIAS:
                item["status"], item["sub"] = "velho", f"Emitida há {age} dias · o banco pede até {PRAZO_MATRICULA_DIAS}"
    elif kind == "cnd_itr" and f.get("valid_until"):
        item["sub"] = f"Válida até {_br(f['valid_until'])}"
        if f["valid_until"] < today.isoformat():
            item["status"], item["sub"] = "velho", f"Venceu em {_br(f['valid_until'])}"
    elif kind == "ccir" and f.get("year"):
        item["sub"] = f"Exercício {f['year']}"
    elif base(kind) == "outro":
        item["anexo"] = f.get("anexo") != "não"
        item["sub"] = " · ".join(x for x in [OUTROS.get(f.get("tipo", ""), ""), item["sub"], "vai como anexo dos laudos" if item["anexo"] else ""] if x)
    elif kind in ("car_recibo", "car_demonstrativo") and f.get("number"):
        item["sub"] = f["number"] + (f" · {f['situacao']}" if f.get("situacao") else "")
    return item


def list_docs(db: Session, scope: Any, property_id: Any, today: date | None = None) -> dict[str, Any]:
    prop = _prop(db, scope, property_id)
    org = _org(scope)
    today = today or date.today()
    for kind in ("ccir", "cnd_itr"):
        _backfill(db, org, prop.id, kind)
    rows = (_org_q(db, AreaPropertyDocVersion, org).filter(AreaPropertyDocVersion.property_id == prop.id, AreaPropertyDocVersion.status == "atual").all())
    atuais = {v.doc_kind: v for v in rows}
    counts = dict(_org_q(db, AreaPropertyDocVersion, org).filter(AreaPropertyDocVersion.property_id == prop.id)
                  .with_entities(AreaPropertyDocVersion.doc_kind, func.count(AreaPropertyDocVersion.id)).group_by(AreaPropertyDocVersion.doc_kind).all())
    kinds = ["ccir", "cnd_itr"] + [f"matricula:{m}" for m in matriculas(prop)]
    kinds += [k for k in atuais if k.startswith("matricula:") and k not in kinds]
    kinds += ["car_recibo", "car_demonstrativo", "art", "geo"]
    kinds += sorted((k for k in atuais if k.startswith("outro:")), key=lambda k: int(digits(k)))
    dispensa = _dispensas(db, org, prop.id)
    items = []
    for kind in kinds:
        it = _item(kind, atuais.get(kind), today)
        it["versions"] = int(counts.get(kind, 0))
        if it["status"] == "falta" and kind in dispensa:
            it["status"], it["sub"] = "dispensado", "Não se aplica" + (f" · “{dispensa[kind]}”" if dispensa[kind] else "")
        items.append(it)
    needed = [i for i in items if i["status"] not in ("opcional", "dispensado") and i["grupo"] == "pedidos"]
    db.commit()  # guarda a versão 1 dos documentos antigos
    return {"items": items, "done": sum(1 for i in needed if i["status"] in ("ok", "velho")), "total": len(needed),
            "late": sum(1 for i in items if i["status"] == "velho"), "missing": sum(1 for i in items if i["status"] == "falta")}


def _field_line(kind: str, fields: dict) -> list[dict[str, str]]:
    out = []
    for key, name in CAMPOS.get(base(kind), []):
        val = (fields or {}).get(key, "")
        if val and key != "office":
            out.append({"label": name, "value": _shown(kind, key, val)})
    return out


def _deadline_events(db: Session, org: int | None, property_id: int, kind: str, vers: list[AreaPropertyDocVersion], evs: list[AreaPropertyDocEvent], today: date) -> bool:
    if base(kind) != "matricula":
        return False
    done = {e.version for e in evs if e.kind == "prazo"}
    added = False
    for v in vers:
        iso = (v.fields or {}).get("issued_on", "")
        if v.version in done or not iso or v.status == "apagada":
            continue
        limit = date.fromisoformat(iso) + timedelta(days=PRAZO_MATRICULA_DIAS + 1)
        end = v.ended_at.date() if v.ended_at else today
        if limit <= end and limit <= today:
            _event(db, org, property_id, kind, v.version, "prazo", meta={"dias": PRAZO_MATRICULA_DIAS}, at=max(datetime.combine(limit, datetime.min.time()), v.uploaded_at or datetime.min))
            added = True
    return added


def history(db: Session, scope: Any, property_id: Any, kind: str, today: date | None = None) -> dict[str, Any]:
    prop = _prop(db, scope, property_id)
    kind = check_kind(kind)
    org = _org(scope)
    today = today or date.today()
    vers = _backfill(db, org, prop.id, kind)

    def events() -> list[AreaPropertyDocEvent]:
        return (_org_q(db, AreaPropertyDocEvent, org).filter(AreaPropertyDocEvent.property_id == prop.id, AreaPropertyDocEvent.doc_kind == kind)
                .order_by(AreaPropertyDocEvent.at.desc(), AreaPropertyDocEvent.id.desc()).all())
    evs = events()
    if _deadline_events(db, org, prop.id, kind, vers, evs, today):
        db.flush()
        evs = events()
    db.commit()
    laudos: dict[int, list[str]] = {}
    for e in evs:
        if e.kind == "laudo":
            laudos.setdefault(e.version, []).append((e.meta or {}).get("laudo", ""))
    out_v = {v.version: {"version": v.version, "status": v.status, "file_name": v.file_name, "pages": v.pages, "fields": _field_line(kind, v.fields or {}),
                         "uploaded_at": _when(v.uploaded_at), "by": v.uploaded_by, "ended_at": _when(v.ended_at), "laudos": laudos.get(v.version, []),
                         "can_restore": v.status in ("trocada", "retirada")} for v in vers}
    out_e = []
    shown_card: set[int] = set()
    for e in evs:
        meta = e.meta or {}
        title = EVENTO.get(e.kind, "").format(v=e.version, a=meta.get("antes", ""), laudo=meta.get("laudo", ""), dias=meta.get("dias", PRAZO_MATRICULA_DIAS))
        text = ""
        if e.kind in ("enviado", "trocado"):
            text = " · ".join(x for x in [f"Enviada por {e.by}" if e.by else "", meta.get("file", ""), (f"{meta['pages']} página" if meta.get("pages") == 1 else f"{meta['pages']} páginas") if meta.get("pages") else ""] if x)
        elif e.kind == "lido":
            text = " · ".join(f"{x['label']} {x['value']}" for x in _field_line(kind, meta.get("fields") or {}))
        elif e.kind == "laudo":
            text = f"A versão {e.version} foi anexada ao laudo."
        elif e.kind in ("retirado", "apagado"):
            text = " · ".join(x for x in [f"Por {e.by}" if e.by else "", f"motivo: {e.note}" if e.note else ""] if x)
        elif e.kind == "voltou":
            text = f"Por {e.by}" if e.by else ""
        elif e.kind == "prazo":
            text = "O banco costuma pedir certidão de inteiro teor com até 60 dias."
        item = {"kind": e.kind, "title": title, "text": text, "at": _when(e.at), "month": e.at.strftime("%Y-%m") if e.at else "", "version": e.version}
        if e.kind in ("enviado", "trocado") and e.version in out_v and e.version not in shown_card:
            item["card"] = out_v[e.version]
            shown_card.add(e.version)
        out_e.append(item)
    atual_f = next((v.fields for v in vers if v.status == "atual"), None) or (vers[-1].fields if vers else None)
    return {"kind": kind, "label": label(kind, atual_f), "property": prop.name, "versions": len(vers), "laudos": sum(len(x) for x in laudos.values()), "events": out_e}
