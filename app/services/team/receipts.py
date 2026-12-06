"""Recibo do acerto (PDF) e envio para assinatura eletrônica pelo módulo Assinatura de documentos.

A pessoa assina por um link individual (WhatsApp ou e-mail), sem conta no SiSFarm, com validade,
consentimento e evidências guardadas pelo módulo de assinatura. É assinatura eletrônica, não
assinatura digital qualificada ICP-Brasil.
"""

from __future__ import annotations

from io import BytesIO

from reportlab.lib.colors import HexColor
from reportlab.lib.pagesizes import A4
from reportlab.pdfgen import canvas
from sqlalchemy.orm import Session

from app.models import Farm, User
from app.models.signed_document import SigningDocument
from app.models.team import LaborSettlement, LaborSettlementItem, TeamWorker
from app.services.team.access import TeamAccess, require


def _brl(value) -> str:
    n = round(float(value or 0), 2)
    s = f"{abs(n):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return ("-" if n < 0 else "") + "R$ " + s


def find_item(db: Session, organization_id: int, settlement_id: int, worker_id: int) -> tuple[LaborSettlement, LaborSettlementItem]:
    s = db.get(LaborSettlement, settlement_id)
    if not s or s.organization_id != organization_id:
        raise ValueError("Acerto não encontrado.")
    item = next((i for i in s.items if i.worker_id == worker_id), None)
    if item is None:
        raise ValueError("Esta pessoa não está neste acerto.")
    if s.status != "confirmado":
        raise ValueError("Este acerto foi cancelado.")
    return s, item


def build_receipt_pdf(farm: Farm, settlement: LaborSettlement, item: LaborSettlementItem, worker: TeamWorker) -> bytes:
    buf = BytesIO()
    c = canvas.Canvas(buf, pagesize=A4)
    w, h = A4
    ink, sub, line = HexColor("#16201A"), HexColor("#5B6660"), HexColor("#E3E8E2")
    y = h - 64
    c.setFillColor(ink)
    c.setFont("Helvetica-Bold", 18)
    c.drawString(56, y, "Recibo de pagamento")
    c.setFont("Helvetica", 10)
    c.setFillColor(sub)
    c.drawString(56, y - 18, f"{farm.name} · período de {settlement.period_start:%d/%m/%Y} a {settlement.period_end:%d/%m/%Y}")
    y -= 56
    rows = [("Nome", worker.name + (f" ({worker.nickname})" if worker.nickname else ""))]
    if worker.cpf:
        rows.append(("CPF", worker.cpf))
    rows += [
        ("Dias trabalhados", f"{float(item.days):g}".replace(".", ",")),
        ("Trabalhado no período", _brl(item.worked_amount)),
    ]
    if float(item.fixed_adjustment or 0):
        rows.append(("Ajuste do salário do mês", _brl(item.fixed_adjustment)))
    if float(item.advances_deducted or 0):
        rows.append(("Vales descontados", "-" + _brl(item.advances_deducted)))
    rows.append(("Valor recebido", _brl(item.net_amount)))
    for label, value in rows:
        c.setStrokeColor(line)
        c.line(56, y - 6, w - 56, y - 6)
        c.setFillColor(sub)
        c.setFont("Helvetica", 11)
        c.drawString(56, y, label)
        c.setFillColor(ink)
        c.setFont("Helvetica-Bold" if label == "Valor recebido" else "Helvetica", 11)
        c.drawRightString(w - 56, y, value)
        y -= 26
    y -= 18
    c.setFont("Helvetica", 11)
    c.setFillColor(ink)
    text = c.beginText(56, y)
    text.setLeading(16)
    for part in (
        f"Declaro que recebi de {farm.name} a importância de {_brl(item.net_amount)},",
        f"referente aos serviços prestados de {settlement.period_start:%d/%m/%Y} a {settlement.period_end:%d/%m/%Y},",
        "já descontados os vales recebidos no período.",
    ):
        text.textLine(part)
    c.drawText(text)
    y -= 110
    c.setStrokeColor(ink)
    c.line(56, y, 320, y)
    c.setFont("Helvetica", 10)
    c.drawString(56, y - 14, worker.name)
    c.setFillColor(sub)
    c.setFont("Helvetica", 8.5)
    c.drawString(56, 48, "Pode ser assinado no papel ou eletronicamente pelo link enviado. Assinatura eletrônica com registro de")
    c.drawString(56, 37, "evidências; não é assinatura digital qualificada ICP-Brasil.")
    c.showPage()
    c.save()
    return buf.getvalue()


def check_signer(worker: TeamWorker, channel: str) -> None:
    """Confere tudo antes de criar o documento: sem isso o envio falharia depois de o documento existir."""
    from app.services.document_signing.electronic import normalize_br_whatsapp, validate_cpf

    name = worker.display_name
    if len((worker.name or "").strip()) < 2:
        raise ValueError(f"Confira o nome de {name} no cadastro.")
    if channel == "whatsapp" and not normalize_br_whatsapp(worker.phone):
        raise ValueError(f"Cadastre um telefone com DDD para {name} para enviar pelo WhatsApp.")
    if channel == "email" and (not worker.email or "@" not in worker.email):
        raise ValueError(f"Cadastre o e-mail de {name} para enviar por e-mail.")
    if worker.cpf:
        try:
            validate_cpf(worker.cpf)
        except ValueError:
            raise ValueError(f"O CPF de {name} está inválido. Corrija no cadastro da pessoa (ou apague) e envie de novo.") from None


def send_for_signature(
    db: Session, access: TeamAccess, *, user: User, farm: Farm, settlement_id: int, worker_id: int, channel: str,
    base_url: str,
) -> dict:
    """Cria o documento no módulo de assinatura e manda o link individual para a pessoa assinar."""
    require(access, "settle")
    from app.services.document_signing import electronic, workflow

    s, item = find_item(db, farm.organization_id, settlement_id, worker_id)
    worker = db.get(TeamWorker, worker_id)
    check_signer(worker, channel)
    created = False
    doc = db.get(SigningDocument, item.signing_document_id) if item.signing_document_id else None
    if doc is None:
        pdf = build_receipt_pdf(farm, s, item, worker)
        doc_id = workflow.import_pdf(
            db, user, farm.id, f"recibo-{s.period_end:%Y%m%d}-{worker.id}.pdf", pdf,
            title=f"Recibo · {worker.display_name} · {s.period_start:%d/%m} a {s.period_end:%d/%m/%Y}",
            category="Recibos", owner_signs=False, signing_policy="electronic", notify_owner_app=True,
        )
        item.signing_document_id = doc_id
        db.commit()
        doc = db.get(SigningDocument, doc_id)
        created = True
    try:
        _signer, sign_url, sent, err, share = electronic.create_external_signer(
            db, doc=doc, farm=farm, sender=user, name=worker.name, email=worker.email, phone=worker.phone,
            channel=channel, role_label="Recebedor", base_url=base_url, cpf_raw=worker.cpf or None,
        )
    except Exception:
        # nada foi enviado: não deixa um documento órfão na Assinatura de documentos
        db.rollback()
        if created:
            workflow.delete_document(db, user, farm.id, doc_id)
            item.signing_document_id = None
            db.commit()
        raise
    return {"document_id": doc.id, "sent": bool(sent), "error": err, "whatsapp_share_url": share or None,
            "document_url": f"/assinatura-digital/documentos/{doc.id}"}
