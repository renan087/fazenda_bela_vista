"""Motor de sincronização do app (PostgreSQL).

ENVIO (push) — cada operação tem ``op_id`` gerado no aparelho:
1. ``INSERT ... ON CONFLICT (op_id) DO NOTHING`` em ``sync_operations``, na mesma transação da
   escrita. Dois envios simultâneos do mesmo ``op_id``: o segundo espera o primeiro terminar e
   recebe o resultado guardado. Mesmo ``op_id`` com conteúdo, usuário ou organização diferentes é
   recusado sem revelar nada.
2. Cada operação roda em um SAVEPOINT: uma falha não desfaz as outras do lote.
3. Resultados: ``applied`` | ``conflict`` | ``rejected`` | ``quarantined`` (guardados e repetidos
   em reenvios) e ``held`` | ``retry`` (não guardados: o app tenta de novo depois).

RECEBIMENTO (pull) — log ``sync_changes`` gravado por gatilhos, cursor = ``xid8`` da transação:
- ``current_watermark()`` = ``pg_snapshot_xmin(pg_current_snapshot())``: toda transação com xid
  menor já terminou. O pull devolve mudanças com ``w <= txid < watermark``; transações ainda abertas
  (mesmo que tenham xid menor que outras já confirmadas) ficam para o próximo pull. Assim nada é
  pulado, ao contrário de uma sequence, cuja ordem de geração difere da ordem de confirmação.
- Primeira carga: o app lê o watermark ANTES das páginas de snapshot e depois continua do
  watermark. Reenvios são inofensivos (o app aplica por ``version``).
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from dataclasses import dataclass, field as dc_field
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core import permissions_catalog as perms
from app.core.timezone import utc_now
from app.models import MobileDevice, MobileOfflineGrant, SyncOperation, User
from app.services.data_change_audit import reset_data_change_audit_context, set_data_change_audit_context
from app.services.farm_plan_guard import FarmPlanRestriction, bind_farm_plan_actor
from app.services.mobile.entities import HANDLERS, OpHeld, OpRejected
from app.services.mobile.scope import MobileScope

logger = logging.getLogger(__name__)

ACTIONS = ("create", "update", "delete")
FINAL_STATUSES = ("applied", "conflict", "rejected", "quarantined")
CLOCK_SKEW = timedelta(minutes=10)


@dataclass
class OpIn:
    op_id: uuid.UUID
    entity: str
    action: str
    record_uuid: uuid.UUID
    base_version: int | None
    payload: dict[str, Any]
    client_created_at: datetime | None
    grant_id: uuid.UUID | None


@dataclass
class OpResult:
    op_id: str
    status: str
    code: str | None = None
    message: str | None = None
    field: str | None = None
    version: int | None = None
    server: dict[str, Any] | None = None
    extra: dict[str, Any] = dc_field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        data = {"op_id": self.op_id, "status": self.status}
        for key in ("code", "message", "field", "version", "server"):
            value = getattr(self, key)
            if value is not None:
                data[key] = value
        data.update(self.extra)
        return data


class _Held(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def payload_hash(op: OpIn) -> str:
    body = {
        "entity": op.entity,
        "action": op.action,
        "record_uuid": str(op.record_uuid),
        "base_version": op.base_version,
        "payload": op.payload,
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


# --- Envio ---------------------------------------------------------------------------------------

def push(db: Session, user: User, device: MobileDevice, scope: MobileScope, ops: list[OpIn]) -> list[dict]:
    bind_farm_plan_actor(db, user)
    audit_token = set_data_change_audit_context(
        actor_user_id=user.id,
        actor_email=user.email,
        organization_id=scope.organization_id,
        http_method="POST",
        path="/api/m1/sync/push",
        user_agent=f"SiSFarm Mobile {device.app_version} ({device.platform}; {device.id})"[:400],
    )
    try:
        results = [_push_one(db, user, device, scope, op).as_dict() for op in ops]
        db.commit()
        return results
    finally:
        reset_data_change_audit_context(audit_token)


def _push_one(db: Session, user: User, device: MobileDevice, scope: MobileScope, op: OpIn) -> OpResult:
    op_key = str(op.op_id)
    handler = HANDLERS.get(op.entity)
    if handler is None or op.action not in ACTIONS or op.action not in getattr(handler, "push_actions", ACTIONS):
        return OpResult(op_key, "rejected", "unsupported", "Operação não suportada por esta versão do servidor.")
    digest = payload_hash(op)
    savepoint = db.begin_nested()
    try:
        inserted = db.execute(
            pg_insert(SyncOperation.__table__)
            .values(
                op_id=op.op_id,
                organization_id=scope.organization_id,
                user_id=user.id,
                device_id=device.id,
                entity=op.entity,
                action=op.action,
                record_uuid=op.record_uuid,
                payload_hash=digest,
                status="processing",
                result_json="{}",
                grant_id=op.grant_id,
                client_created_at=op.client_created_at,
            )
            .on_conflict_do_nothing(index_elements=["op_id"])
            .returning(SyncOperation.__table__.c.op_id)
        ).scalar_one_or_none()
        if inserted is None:
            existing = db.execute(select(SyncOperation).where(SyncOperation.op_id == op.op_id)).scalar_one()
            savepoint.commit()
            same_owner = existing.organization_id == scope.organization_id and existing.user_id == user.id
            if not same_owner or existing.payload_hash != digest:
                logger.warning("op_id reutilizado com conteúdo diferente (device=%s op=%s)", device.id, op_key)
                return OpResult(op_key, "rejected", "op_id_reused", "Identificador de operação já utilizado.")
            stored = json.loads(existing.result_json or "{}")
            stored.update({"op_id": op_key, "status": existing.status, "replayed": True})
            return OpResult(op_key, existing.status, extra={k: v for k, v in stored.items() if k not in ("op_id", "status")})

        result = _apply(db, user, device, scope, handler, op)
        row = db.get(SyncOperation, op.op_id)
        row.status = result.status
        row.result_json = json.dumps({k: v for k, v in result.as_dict().items() if k not in ("op_id", "status")}, default=str)
        if result.status == "quarantined":
            row.payload_json = json.dumps(op.payload, default=str)
        db.flush()
        savepoint.commit()
        return result
    except (_Held, OpHeld) as held:
        savepoint.rollback()
        return OpResult(op_key, "held", held.code, held.message)
    except FarmPlanRestriction as restriction:
        savepoint.rollback()
        return OpResult(op_key, "held", "plan_limit", str(restriction.detail))
    except IntegrityError:
        savepoint.rollback()
        logger.info("Conflito de integridade ao aplicar op %s; o app tentará novamente.", op_key)
        return OpResult(op_key, "retry", "integrity", "Tente novamente.")
    except Exception:
        savepoint.rollback()
        logger.exception("Falha inesperada ao aplicar op %s", op_key)
        return OpResult(op_key, "retry", "server_error", "Falha temporária no servidor.")


def _authorization(db: Session, user: User, device: MobileDevice, scope: MobileScope, module: str,
                   farm_ids: set[int], op: OpIn, needs_delete: bool) -> str:
    """'ok' | 'quarantine' | 'forbidden'. Operações feitas offline com autorização válida na época,
    mas cujo acesso foi retirado depois, vão para quarentena (revisão humana), não para o lixo."""
    allowed_now = scope.can_write(module) and farm_ids <= scope.farm_ids
    if needs_delete:
        allowed_now = allowed_now and perms.DATA_DELETE in scope.permissions
    if allowed_now:
        return "ok"
    if op.grant_id is None or op.client_created_at is None:
        return "forbidden"
    grant = db.get(MobileOfflineGrant, op.grant_id)
    if not grant or grant.device_id != device.id or grant.user_id != user.id:
        return "forbidden"
    created = _aware(op.client_created_at)
    now = utc_now()
    if created > now + CLOCK_SKEW or created < _aware(grant.issued_at) - CLOCK_SKEW or created > _aware(grant.expires_at):
        return "forbidden"
    modules = json.loads(grant.permissions_json or "{}")
    granted_farms = set(json.loads(grant.farm_ids_json or "[]"))
    if grant.read_only or not modules.get(module, {}).get("write") or not farm_ids <= granted_farms:
        return "forbidden"
    return "quarantine"


def _apply_custom(db: Session, user: User, device: MobileDevice, scope: MobileScope, handler, op: OpIn) -> OpResult:
    """Entidade de envio com regra própria (ex.: observação de praga): valida, autoriza e aplica."""
    op_key = str(op.op_id)
    if not isinstance(op.payload, dict):
        return OpResult(op_key, "rejected", "invalid", "Dados inválidos.")
    try:
        values = handler.validate(db, scope, op.payload)
    except OpRejected as error:
        if error.code != "farm_not_allowed":
            return OpResult(op_key, "rejected", error.code, error.message, error.field)
        target = {int(op.payload.get("farm_id"))} if str(op.payload.get("farm_id", "")).isdigit() else set()
        verdict = _authorization(db, user, device, scope, handler.module, target, op, False) if target else "forbidden"
        if verdict == "quarantine":
            return OpResult(op_key, "quarantined", "access_changed", "Acesso alterado depois do registro: aguarda revisão do administrador.")
        return OpResult(op_key, "rejected", "forbidden", "Sem permissão para registrar nesta fazenda.")
    verdict = _authorization(db, user, device, scope, handler.module, {values["farm_id"]}, op, False)
    if verdict == "quarantine":
        return OpResult(op_key, "quarantined", "access_changed", "Acesso alterado depois do registro: aguarda revisão do administrador.")
    if verdict == "forbidden":
        return OpResult(op_key, "rejected", "forbidden", "Sem permissão para esta operação.")
    if scope.entitlements.read_only:
        raise _Held("billing", "Assinatura com pagamento pendente: o registro fica guardado até a regularização.")
    if scope.user_over_plan_limit:
        raise _Held("user_limit", "Seu usuário está em modo consulta pelo limite do plano.")
    try:
        with db.begin_nested():  # recusa descoberta só ao aplicar: desfaz tudo, mas guarda o resultado
            extra = handler.apply(db, user, op.record_uuid, values)
    except OpRejected as error:
        return OpResult(op_key, "rejected", error.code, error.message, error.field)
    return OpResult(op_key, "applied", version=1, extra=extra)


def _apply(db: Session, user: User, device: MobileDevice, scope: MobileScope, handler, op: OpIn) -> OpResult:
    op_key = str(op.op_id)
    if getattr(handler, "custom", False):
        return _apply_custom(db, user, device, scope, handler, op)
    model = handler.model
    record = db.execute(select(model).where(model.uuid == op.record_uuid).with_for_update()).scalar_one_or_none()

    if record is not None and record.farm_id not in scope.farm_ids:
        # uuid existe em outra organização/fazenda sem acesso: não revela nada.
        return OpResult(op_key, "rejected", "invalid_id", "Registro não encontrado ou sem acesso.")

    values = None
    if op.action in ("create", "update"):
        if not isinstance(op.payload, dict):
            raise OpRejected("invalid", "Dados inválidos.")
        try:
            values = handler.validate(db, scope, op.payload)
        except OpRejected as error:
            if error.code != "farm_not_allowed":
                return OpResult(op_key, "rejected", error.code, error.message, error.field)
            values = None
            target_farms = {int(op.payload.get("farm_id"))} if str(op.payload.get("farm_id", "")).isdigit() else set()
            verdict = _authorization(db, user, device, scope, handler.module, target_farms, op, False) if target_farms else "forbidden"
            if verdict == "quarantine":
                return OpResult(op_key, "quarantined", "access_changed", "Acesso alterado depois do registro: aguarda revisão do administrador.")
            return OpResult(op_key, "rejected", "forbidden", "Sem permissão para registrar nesta fazenda.")

    target_farms = {values["farm_id"]} if values else set()
    if record is not None:
        target_farms.add(record.farm_id)
    needs_delete = op.action == "delete" and getattr(handler, "delete_needs_permission", True)
    verdict = _authorization(db, user, device, scope, handler.module, target_farms, op, needs_delete)
    if verdict == "quarantine":
        return OpResult(op_key, "quarantined", "access_changed", "Acesso alterado depois do registro: aguarda revisão do administrador.")
    if verdict == "forbidden":
        return OpResult(op_key, "rejected", "forbidden", "Sem permissão para esta operação.")
    if scope.entitlements.read_only:
        raise _Held("billing", "Assinatura com pagamento pendente: o registro fica guardado até a regularização.")
    if scope.user_over_plan_limit:
        raise _Held("user_limit", "Seu usuário está em modo consulta pelo limite do plano.")

    if op.action == "create":
        if record is not None:
            if handler.same_values(record, values):
                return OpResult(op_key, "applied", version=record.version, extra={"duplicate": True})
            return OpResult(op_key, "conflict", "exists", "Já existe um registro com este identificador.",
                            version=record.version, server=handler.to_wire(record))
        record = model(uuid=op.record_uuid, **values)
        if hasattr(handler, "before_save"):
            handler.before_save(record, values)
        db.add(record)
        db.flush()
        db.refresh(record)
        return OpResult(op_key, "applied", version=record.version)

    if record is None:
        if op.action == "delete":
            return OpResult(op_key, "applied", extra={"already_deleted": True})
        return OpResult(op_key, "conflict", "deleted", "Este registro foi excluído por outra pessoa.")

    locked = getattr(handler, "locked_reason", None)
    reason = locked(record) if locked else None
    if reason:
        # Lançamento de outro módulo (ex.: fertirrigação): só muda lá.
        return OpResult(op_key, "rejected", "locked", reason, version=record.version, server=handler.to_wire(record))
    blocked = getattr(handler, "delete_blocked", None) if op.action == "delete" else None
    reason = blocked(record) if blocked else None
    if reason:
        # Antes da versão: a ronda que já registrou ocorrências mudou de versão, mas o motivo certo é este.
        return OpResult(op_key, "rejected", "locked", reason, version=record.version, server=handler.to_wire(record))

    if op.base_version is None or record.version != op.base_version:
        return OpResult(op_key, "conflict", "version", "Este registro foi alterado por outra pessoa.",
                        version=record.version, server=handler.to_wire(record))

    if op.action == "delete":
        db.delete(record)
        db.flush()
        return OpResult(op_key, "applied")

    if hasattr(handler, "before_save"):
        handler.before_save(record, values)
    for key, value in values.items():
        setattr(record, key, value)
    db.flush()
    db.refresh(record)
    return OpResult(op_key, "applied", version=record.version)


# --- Recebimento ---------------------------------------------------------------------------------

def current_watermark(db: Session) -> int:
    return int(db.execute(text("SELECT pg_snapshot_xmin(pg_current_snapshot())::text")).scalar_one())


def _pruned_before(db: Session) -> int:
    value = db.execute(text("SELECT value FROM sync_state WHERE key = 'pruned_before_txid'")).scalar_one_or_none()
    return int(value) if value else 0


def readable_entities(scope: MobileScope) -> list[str]:
    return [name for name, handler in HANDLERS.items() if getattr(handler, "pullable", True) and scope.can_read(handler.module)]


def snapshot(db: Session, scope: MobileScope, farm_ids: list[int], entity: str, after_id: int, limit: int) -> dict:
    """Uma página do estado atual de uma entidade nas fazendas pedidas (ordem por id interno)."""
    handler = HANDLERS.get(entity)
    farms = sorted(set(farm_ids) & scope.farm_ids)
    if handler is None or entity not in readable_entities(scope) or not farms:
        return {"items": [], "next_after": None}
    model = handler.model
    rows = db.execute(
        select(model).where(model.farm_id.in_(farms), model.id > after_id).order_by(model.id).limit(limit + 1)
    ).scalars().all()
    more = len(rows) > limit
    rows = rows[:limit]
    items = [
        {"entity": entity, "op": "upsert", "uuid": str(r.uuid), "farm_id": r.farm_id, "version": r.version,
         "data": handler.to_wire(r)}
        for r in rows
    ]
    return {"items": items, "next_after": rows[-1].id if more else None}


def encode_cursor(data: dict) -> str:
    return ".".join(str(data[k]) for k in ("w", "u", "x", "i") if k in data)


def decode_cursor(value: str) -> dict:
    parts = [int(p) for p in value.split(".")]
    if len(parts) not in (1, 4) or any(p < 0 for p in parts):
        raise ValueError("cursor")
    return dict(zip(("w", "u", "x", "i"), parts))


def pull(db: Session, scope: MobileScope, cursor: str, limit: int) -> dict:
    position = decode_cursor(cursor)
    watermark = current_watermark(db)
    # Cursor antigo demais (log podado) ou à frente do servidor (banco restaurado em outra instância,
    # com contador de transações menor): carga completa, para o aparelho não perder alterações.
    if position["w"] < _pruned_before(db) or position["w"] > watermark:
        return {"reset": True, "items": [], "cursor": None, "has_more": False}
    upper = position.get("u") or watermark
    entities = readable_entities(scope)
    farms = sorted(scope.farm_ids)
    if not entities or not farms:
        return {"items": [], "cursor": encode_cursor({"w": upper}), "has_more": False}
    after_x, after_i = position.get("x", 0), position.get("i", 0)
    rows = db.execute(
        text(
            """
            SELECT id, txid::text AS txid, entity, record_uuid, farm_id, op, version
            FROM sync_changes
            WHERE txid >= CAST(:w AS xid8) AND txid < CAST(:u AS xid8)
              AND (txid > CAST(:x AS xid8) OR (txid = CAST(:x AS xid8) AND id > :i))
              AND farm_id = ANY(:farms) AND entity = ANY(:entities)
            ORDER BY txid, id
            LIMIT :limit
            """
        ),
        {"w": str(position["w"]), "u": str(upper), "x": str(after_x), "i": after_i,
         "farms": farms, "entities": entities, "limit": limit + 1},
    ).mappings().all()
    more = len(rows) > limit
    rows = rows[:limit]

    # Estado atual dos registros citados (um SELECT por entidade).
    current: dict[tuple[str, str], Any] = {}
    for entity in {r["entity"] for r in rows if r["op"] == "U"}:
        handler = HANDLERS[entity]
        uuids = [r["record_uuid"] for r in rows if r["entity"] == entity and r["op"] == "U"]
        for record in db.execute(select(handler.model).where(handler.model.uuid.in_(uuids))).scalars():
            current[(entity, str(record.uuid))] = record

    items: list[dict] = []
    seen: set[tuple[str, str, int | None]] = set()
    for r in rows:
        key = (r["entity"], str(r["record_uuid"]), r["farm_id"])
        if r["op"] == "D":
            items.append({"entity": r["entity"], "op": "delete", "uuid": key[1], "farm_id": r["farm_id"], "version": r["version"]})
            continue
        record = current.get((r["entity"], key[1]))
        if record is None or key in seen:
            continue  # excluído depois: a exclusão vem em seguida no log
        seen.add(key)
        if record.farm_id not in scope.farm_ids:
            items.append({"entity": r["entity"], "op": "delete", "uuid": key[1], "farm_id": r["farm_id"], "version": record.version})
            continue
        items.append({"entity": r["entity"], "op": "upsert", "uuid": key[1], "farm_id": record.farm_id,
                      "version": record.version, "data": HANDLERS[r["entity"]].to_wire(record)})

    if more:
        last = rows[-1]
        next_cursor = encode_cursor({"w": position["w"], "u": upper, "x": int(last["txid"]), "i": last["id"]})
    else:
        next_cursor = encode_cursor({"w": upper})
    return {"items": items, "cursor": next_cursor, "has_more": more}


def prune_changes(db: Session) -> int:
    """Apaga o log antigo e registra o limite; apps com cursor anterior refazem a carga."""
    cutoff = utc_now() - timedelta(days=get_settings().mobile_sync_change_retention_days)
    max_txid = db.execute(
        text("SELECT max(txid)::text FROM sync_changes WHERE changed_at < :cutoff"), {"cutoff": cutoff}
    ).scalar_one_or_none()
    if not max_txid:
        return 0
    deleted = db.execute(text("DELETE FROM sync_changes WHERE changed_at < :cutoff"), {"cutoff": cutoff}).rowcount
    db.execute(
        text(
            """
            INSERT INTO sync_state (key, value) VALUES ('pruned_before_txid', :v)
            ON CONFLICT (key) DO UPDATE SET value = GREATEST(sync_state.value::numeric, EXCLUDED.value::numeric)::text
            """
        ),
        {"v": str(int(max_txid) + 1)},
    )
    db.commit()
    return deleted
