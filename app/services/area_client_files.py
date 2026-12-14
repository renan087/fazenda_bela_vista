"""Documentos pessoais guardados na ficha do cliente do SiSGeo (CNH, RG, comprovante de residência).

Só quem enxerga o cliente chega ao arquivo: toda leitura passa antes por `area_records.get_client`. Foto é regravada em
JPG (sai sem localização e sem nada escondido no arquivo); PDF fica como veio.
"""

from __future__ import annotations

import io
import re
from typing import Any

from PIL import Image, ImageOps
from sqlalchemy.orm import Session, undefer

from app.models.area_record import AreaClientDocument
from app.services.area_records import AreaRecordError, _clean, get_client

MAX_BYTES = 10 * 1024 * 1024
MAX_PER_CLIENT = 20
MAX_SIDE_PX = 2400


def prepare(raw: bytes) -> tuple[bytes, str]:
    """Confere o arquivo e devolve `(conteúdo, tipo)` pronto para guardar."""
    if not raw:
        raise AreaRecordError("Escolha uma foto ou um PDF do documento.")
    if len(raw) > MAX_BYTES:
        raise AreaRecordError("O arquivo passa de 10 MB. Envie um menor.")
    if raw.lstrip()[:4] == b"%PDF":
        return raw, "application/pdf"
    try:
        with Image.open(io.BytesIO(raw)) as source:
            image = ImageOps.exif_transpose(source).convert("RGB")
            image.thumbnail((MAX_SIDE_PX, MAX_SIDE_PX), Image.Resampling.LANCZOS)
            out = io.BytesIO()
            image.save(out, format="JPEG", quality=88, optimize=True)
    except Exception as exc:
        raise AreaRecordError("Este arquivo não abre. Envie uma foto JPG ou PNG, ou um PDF.") from exc
    return out.getvalue(), "image/jpeg"


def _rows(db: Session, client_id: int):
    return db.query(AreaClientDocument).filter(AreaClientDocument.client_id == client_id)


def _free_name(db: Session, client_id: int, wanted: Any, skip: int | None = None) -> str:
    """Frente e verso com o mesmo nome viram "CNH" e "CNH (2)"."""
    base = _clean(wanted, 60) or "Documento"
    used = {name.casefold() for doc_id, name in _rows(db, client_id).with_entities(AreaClientDocument.id, AreaClientDocument.name) if doc_id != skip}
    name, n = base, 2
    while name.casefold() in used:
        name, n = f"{base[:54]} ({n})", n + 1
    return name


def save(db: Session, scope: Any, client_id: Any, *, name: Any, file: tuple[bytes, str] | None, user_email: str, document_id: Any = None) -> AreaClientDocument:
    """Guarda um documento novo, ou troca o nome e o arquivo de um que já existe. `file` vem de `prepare`."""
    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página e tente de novo.")
    if document_id:
        row = _rows(db, client.id).filter(AreaClientDocument.id == int(document_id)).first()
        if row is None:
            raise AreaRecordError("Esse documento não está mais guardado. Atualize a página.")
    else:
        if file is None:
            raise AreaRecordError("Escolha uma foto ou um PDF do documento.")
        if _rows(db, client.id).count() >= MAX_PER_CLIENT:
            raise AreaRecordError(f"Cada cliente guarda até {MAX_PER_CLIENT} documentos. Exclua um que não usa mais.")
        row = AreaClientDocument(organization_id=client.organization_id, client_id=client.id, created_by=client.created_by or user_email)
    row.name = _free_name(db, client.id, name, row.id)
    if file is not None:
        row.content, row.content_type = file
        row.size_bytes = len(file[0])
    db.add(row)
    db.flush()
    return row


def read(db: Session, scope: Any, client_id: Any, document_id: int) -> tuple[bytes, str, str] | None:
    """`(conteúdo, tipo, nome do arquivo)`, ou None se o cliente não for de quem pediu."""
    client = get_client(db, scope, client_id)
    row = _rows(db, client.id).options(undefer(AreaClientDocument.content)).filter(AreaClientDocument.id == document_id).first() if client else None
    if row is None:
        return None
    stem = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', " ", f"{row.name} - {client.name}").strip()
    return row.content, row.content_type, f"{stem}.{'pdf' if row.content_type == 'application/pdf' else 'jpg'}"


def delete(db: Session, scope: Any, client_id: Any, document_id: int) -> None:
    client = get_client(db, scope, client_id)
    if client is None or not _rows(db, client.id).filter(AreaClientDocument.id == document_id).delete(synchronize_session=False):
        raise AreaRecordError("Esse documento não está mais guardado. Atualize a página.")


def delete_for_client(db: Session, client_id: int) -> None:
    _rows(db, client_id).delete(synchronize_session=False)


def by_client(db: Session, client_ids: list[int]) -> dict[int, list[dict[str, Any]]]:
    """Lista para a ficha, sem carregar os arquivos."""
    out: dict[int, list[dict[str, Any]]] = {}
    if not client_ids:
        return out
    for row in db.query(AreaClientDocument).filter(AreaClientDocument.client_id.in_(client_ids)).order_by(AreaClientDocument.id):
        out.setdefault(row.client_id, []).append({
            "id": row.id, "name": row.name, "pdf": row.content_type == "application/pdf", "size": row.size_bytes,
            "saved_at": row.updated_at.isoformat() if row.updated_at else "",
        })
    return out
