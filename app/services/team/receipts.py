"""Recibo do acerto (PDF) e envio para assinatura eletrônica pelo módulo Assinatura de documentos.

A pessoa assina por um link individual (WhatsApp ou e-mail), sem conta no SiSFarm, com validade,
consentimento e evidências guardadas pelo módulo de assinatura. É assinatura eletrônica, não
assinatura digital qualificada ICP-Brasil.
"""

from __future__ import annotations

from io import BytesIO

from reportlab.lib.colors import HexColor
from reportlab.lib.pagesizes import A4
from reportlab.pdfbase.pdfmetrics import stringWidth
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


SIGN_X = 56
STAMP_H = 80.0


def stamp_size(signer_name: str) -> tuple[float, float]:
    """Largura do carimbo completo para o nome caber inteiro no tamanho normal (8,6 pt), sem encolher.

    Mesma conta do desenho do carimbo: texto à esquerda, QR Code à direita (até 46 pt nesta altura).
    """
    name_w = stringWidth((signer_name or "").strip().upper(), "Helvetica-Bold", 8.6)
    other_w = stringWidth("CPF •••.000.000-•• · Via WhatsApp", "Helvetica", 6.6)
    need = max(name_w, other_w) + 4
    width = need + 2 * 10 + 46 + 6
    return round(min(max(width, 230.0), 440.0), 2), STAMP_H


def stamp_box(settlement: LaborSettlement, item: LaborSettlementItem, worker: TeamWorker) -> list[float]:
    """Retângulo do carimbo (pontos do PDF, origem embaixo à esquerda), apoiado logo acima da linha de assinatura."""
    w, h = stamp_size(worker.name)
    line_y = _layout(item, worker)["line_y"]
    return [SIGN_X, round(line_y + 4, 2), round(SIGN_X + w, 2), round(line_y + 4 + h, 2)]


def _rows(item: LaborSettlementItem, worker: TeamWorker) -> list[tuple[str, str]]:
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
    return rows


def _layout(item: LaborSettlementItem, worker: TeamWorker) -> dict:
    h = A4[1]
    rows_y = h - 64 - 56
    text_y = rows_y - 26 * len(_rows(item, worker)) - 18
    # espaço para o carimbo completo entre a declaração e a linha
    line_y = text_y - 32 - 18 - STAMP_H - 4
    return {"rows_y": rows_y, "text_y": text_y, "line_y": line_y}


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
    lay = _layout(item, worker)
    y = lay["rows_y"]
    for label, value in _rows(item, worker):
        c.setStrokeColor(line)
        c.line(56, y - 6, w - 56, y - 6)
        c.setFillColor(sub)
        c.setFont("Helvetica", 11)
        c.drawString(56, y, label)
        c.setFillColor(ink)
        c.setFont("Helvetica-Bold" if label == "Valor recebido" else "Helvetica", 11)
        c.drawRightString(w - 56, y, value)
        y -= 26
    y = lay["text_y"]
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
    y = lay["line_y"]
    c.setStrokeColor(ink)
    c.line(SIGN_X, y, SIGN_X + max(264.0, stamp_size(worker.name)[0]), y)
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
            appearance={"visible": True, "style": "full", "page": 0, "box": stamp_box(s, item, worker)},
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
