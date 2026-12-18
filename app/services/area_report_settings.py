"""Aba Laudos das Configurações do SiSGeo: quem assina, numeração, rodapé e o modelo de cada laudo.

Avaliação, capacidade de apascentamento e produção agropecuária leem daqui o número, o rodapé, as partes que saem e o texto
final. O laudo de uso do solo tem número próprio (o da verificação pelo QR code) e a relação de semoventes segue o modelo fixo
da relação: os dois aparecem na aba, sem partes para escolher. Desenho aprovado no canvas LFkNmnay… em 18/12/2026.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any

from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models.area_report_settings import AreaReportNumber, AreaReportSettings
from app.services.area_records import AreaRecordError, _clean, _org, _org_filter

MAX_TEXT = 1500
CAMPOS = {
    "imóvel": "Nome do imóvel",
    "município": "Município do imóvel",
    "proprietários": "Proprietário(s) do imóvel",
    "cliente": "Nome do cliente",
    "valor total": "Valor do laudo",
    "técnico": "Técnico que assina",
    "data": "Data de emissão",
}

# chave, título, explicação, obrigatória
_PROD_PARTS = [
    ("resumo", "Resumo técnico", "Conclusão, receita, custo e margem da produção"),
    ("mapa", "Mapa dos imóveis", "Perímetros e pastos da análise de uso do solo"),
    ("rebanho", "Evolução do rebanho", "Categorias do ano, índices e vendas da planilha"),
    ("receita", "Receita e custos", "Quadro da planilha, item por item"),
    ("capacidade", "Capacidade dos pastos", "UA da produção × o que o pasto sustenta no ano"),
    ("cadastro", "Conferência com o cadastro", "Semoventes do cliente nos 4 grupos de idade"),
]

MODELOS: list[dict] = [
    {"pg": "6 páginas", "key": "uso", "t": "Uso do solo", "s": "Análise de área por satélite", "icon": "mapa", "fixo": True,
     "nota": "Tem número próprio, o mesmo da verificação pelo QR code. As partes acompanham a análise."},
    {"pg": "6 páginas e anexos", "key": "avaliacao", "t": "Avaliação do imóvel", "s": "Terra nua, benfeitorias e valor", "icon": "casa",
     "partes": [("capa", "Capa e identificação do imóvel", "Proprietário(s), matrícula, área e município", True),
                ("valor", "Valor da terra nua e benfeitorias", "Cálculo, benfeitorias e valor por componente", True),
                ("pesquisa", "Pesquisa de mercado", "Negócios da região usados na conta", False),
                ("fotos", "Fotos das benfeitorias", "Anexo com as fotos tiradas na avaliação", False),
                ("mapa", "Mapa do imóvel com o uso do solo", "Do último uso do solo analisado", False),
                ("documentos", "Documentos anexados", "Matrícula, CCIR, ITR e outros da ficha, no fim do PDF", False)],
     "texto_t": "Conclusão", "campos": ["imóvel", "município", "proprietários", "valor total", "técnico", "data"],
     "texto": "O valor considera o estado do imóvel {imóvel} e o mercado de terras da região de {município} na data de {data}."},
    {"pg": "3 páginas", "key": "capacidade", "t": "Capacidade de apascentamento", "s": "O que o pasto sustenta", "icon": "folha",
     "partes": [("resumo", "Resumo e parecer", "Capacidade do pasto, rebanho e uso", True),
                ("pastos", "Os pastos do imóvel", "Cada pasto com capim, estado e área", False),
                ("producoes", "Produções do ano no imóvel", "Quadro das produções que usam o pasto", False),
                ("metodo", "Método e referências", "Como a capacidade foi calculada", False)],
     "texto_t": "Parecer", "campos": ["imóvel", "município", "cliente", "técnico", "data"],
     "texto": "A capacidade considera os pastos do imóvel {imóvel} como estavam na data da análise do uso do solo."},
    {"pg": "4 páginas", "key": "producao", "t": "Produção agropecuária", "s": "Rebanho, receita e custos", "icon": "boi",
     "partes": [("dados", "Cadastro e validação", "Cliente, produção, imóveis, custos e assinaturas", True),
                *[(k, t, s, False) for k, t, s in _PROD_PARTS]],
     "texto_t": "Observações", "campos": ["cliente", "município", "técnico", "data"],
     "texto": "Os valores consideram a produção informada por {cliente} e os preços de referência do ano."},
    {"pg": "1 página", "key": "semoventes", "t": "Relação de semoventes", "s": "Animais, valores e marca", "icon": "doc", "fixo": True,
     "nota": "Segue o modelo da relação de semoventes, sem partes para escolher e sem número."},
]
_BY_KEY = {m["key"]: m for m in MODELOS}
NUMBERED = ("avaliacao", "capacidade", "producao")


def _row(db: Session, scope: Any) -> AreaReportSettings | None:
    return _org_filter(db.query(AreaReportSettings), AreaReportSettings, scope).order_by(AreaReportSettings.id).first()


def _owner(scope: Any) -> str:
    return getattr(scope, "owner", "") or ""


def _ensure(db: Session, scope: Any, user_email: str = "") -> AreaReportSettings:
    row = _row(db, scope)
    if row is None:
        row = AreaReportSettings(organization_id=_org(scope), created_by=_owner(scope) or (user_email or "").lower(), prefix="LA", footer=True, models={})
        db.add(row)
        db.flush()
    return row


# --------------------------------------------------------------------------- leitura

def model(db: Session, scope: Any, kind: str, row: AreaReportSettings | None = None) -> dict:
    """Partes ligadas e texto final do modelo, já com o padrão do SiSGeo onde não houve mudança."""
    m = _BY_KEY[kind]
    row = row if row is not None else _row(db, scope)
    saved = ((row.models or {}) if row else {}).get(kind) or {}
    partes = {k: (True if lock else bool((saved.get("partes") or {}).get(k, True))) for k, _, _, lock in m.get("partes", [])}
    texto = saved.get("texto")
    return {"partes": partes, "texto": m.get("texto", "") if texto is None else texto, "editado": _edited(m, saved)}


def _edited(m: dict, saved: dict) -> bool:
    if saved.get("texto") is not None and saved.get("texto") != m.get("texto", ""):
        return True
    return any(not bool((saved.get("partes") or {}).get(k, True)) for k, _, _, lock in m.get("partes", []) if not lock)


def footer_line(db: Session, scope: Any) -> str:
    """Contato da empresa para o rodapé, ou vazio quando o rodapé está desligado."""
    from app.services import area_company

    row = _row(db, scope)
    if row is not None and not row.footer:
        return ""
    return contact(area_company.get(db, scope))


def contact(company: Any) -> str:
    """Endereço curto, telefone e e-mail da empresa, numa linha só."""
    if company is None:
        return ""
    street = ", ".join(x for x in (company.street or "", company.number or "") if x)
    place = " - ".join(x for x in (company.city or "", company.state or "") if x)
    return " · ".join(x for x in (street, place, company.phone or "", company.email or "") if x)


def fill(text: str, values: dict) -> str:
    """Troca {campo} pelo valor; campo sem valor some, sem deixar a chave no papel."""
    def swap(m: re.Match) -> str:
        return str(values.get(m.group(1).strip().lower(), "") or "")

    out = re.sub(r"\{([^{}]{1,30})\}", swap, text or "")
    return re.sub(r"[ \t]{2,}", " ", out).strip()


# --------------------------------------------------------------------------- numeração

def _legacy_max(db: Session, scope: Any, year: int) -> int:
    """Números de avaliação de antes da aba (AAAA/NNN): a sequência continua depois deles."""
    from app.models.area_record import AreaValuationReport

    org = _org(scope)
    q = db.query(AreaValuationReport.number).filter(AreaValuationReport.number.like(f"%{year}/%"))
    q = q.filter(AreaValuationReport.organization_id.is_(None) if org is None else AreaValuationReport.organization_id == org)
    best = 0
    for (n,) in q.all():
        m = re.search(rf"{year}/(\d+)$", n or "")
        if m:
            best = max(best, int(m.group(1)))
    return best


def _next_seq(db: Session, scope: Any, year: int, row: AreaReportSettings | None) -> int:
    used = _org_filter(db.query(func.max(AreaReportNumber.sequence)), AreaReportNumber, scope).filter(AreaReportNumber.year == year).scalar() or 0
    floor = int(((row.models or {}).get("_inicio") or {}).get(str(year), 0) or 0) if row else 0
    return max(used + 1, _legacy_max(db, scope, year) + 1, floor)


def _format(prefix: str, year: int, seq: int) -> str:
    return f"{prefix}-{year}/{seq:04d}" if prefix else f"{year}/{seq:04d}"


def preview_number(db: Session, scope: Any) -> str:
    row = _row(db, scope)
    year = date.today().year
    return _format(row.prefix if row else "LA", year, _next_seq(db, scope, year, row))


def take_number(db: Session, scope: Any, kind: str, ref: str = "", user_email: str = "") -> str:
    """Número do laudo. Com referência, o mesmo laudo gerado de novo mantém o número que já recebeu."""
    ref = (ref or "")[:80]
    if ref:
        found = _org_filter(db.query(AreaReportNumber), AreaReportNumber, scope).filter(AreaReportNumber.kind == kind, AreaReportNumber.ref == ref).first()
        if found:
            return found.number
    row = _row(db, scope)
    year = date.today().year
    seq = _next_seq(db, scope, year, row)
    number = _format(row.prefix if row else "LA", year, seq)
    db.add(AreaReportNumber(organization_id=_org(scope), kind=kind, ref=ref, year=year, sequence=seq, number=number,
                            created_by=_owner(scope) or (user_email or "").lower()))
    db.flush()
    return number


# --------------------------------------------------------------------------- tela

def page_data(db: Session, scope: Any) -> dict:
    from app.services import area_company

    row = _row(db, scope)
    techs = area_company.technicians(db, scope)
    signer = next((t for t in techs if t.is_default), techs[0] if techs else None)
    year = date.today().year
    modelos = []
    for m in MODELOS:
        item = {"key": m["key"], "t": m["t"], "s": m["s"], "icon": m["icon"], "pg": m["pg"], "fixo": bool(m.get("fixo")), "nota": m.get("nota", "")}
        if not m.get("fixo"):
            cur = model(db, scope, m["key"], row)
            item.update({
                "partes": [{"k": k, "t": t, "s": s, "lock": lock, "on": cur["partes"][k]} for k, t, s, lock in m["partes"]],
                "texto": cur["texto"], "texto_padrao": m["texto"], "texto_t": m["texto_t"], "editado": cur["editado"],
                "campos": [{"k": c, "t": CAMPOS[c]} for c in m["campos"]],
            })
        modelos.append(item)
    company = area_company.get(db, scope)
    return {
        "geral": {
            "prefixo": row.prefix if row else "LA", "rodape": row.footer if row else True, "ano": year,
            "proximo": _next_seq(db, scope, year, row), "proximo_t": preview_number(db, scope),
            "assina": signer.id if signer else None,
            "tecnicos": [{"id": t.id, "name": t.name, "role": t.role, "registry": area_company.registry_label(t.registry)} for t in techs],
            "contato": contact(company),
            "empresa": company.name if company else "", "logo": area_company.logo_url(company),
        },
        "modelos": modelos,
    }


def save_general(db: Session, scope: Any, data: dict, user_email: str = "") -> None:
    from app.services import area_company

    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.")
    row = _ensure(db, scope, user_email)
    if "prefixo" in data:
        prefix = re.sub(r"[^A-Z0-9]", "", _clean(data.get("prefixo"), 10).upper())[:6]
        row.prefix = prefix
    if "rodape" in data:
        row.footer = bool(data.get("rodape"))
    if data.get("proximo") not in (None, ""):
        try:
            wanted = int(str(data.get("proximo")).strip())
        except ValueError as exc:
            raise AreaRecordError("O próximo número precisa ser um número inteiro.") from exc
        year = date.today().year
        models = dict(row.models or {})
        models["_inicio"] = {}
        row.models = models
        minimum = _next_seq(db, scope, year, row)
        if wanted < minimum:
            raise AreaRecordError(f"Este ano já foram usados os números até {minimum - 1}. O próximo pode ser {minimum} ou maior.")
        if wanted > 99999:
            raise AreaRecordError("Use um número de até 5 dígitos.")
        row.models = {**models, "_inicio": {str(year): wanted}}
    if data.get("assina"):
        area_company.set_default(db, scope, data["assina"])
    db.flush()


def save_model(db: Session, scope: Any, kind: str, data: dict, user_email: str = "") -> None:
    m = _BY_KEY.get(kind)
    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os dados enviados. Atualize a página e tente de novo.")
    if m is None or m.get("fixo"):
        raise AreaRecordError("Este laudo não tem modelo para editar.")
    row = _ensure(db, scope, user_email)
    partes_in = data.get("partes") or {}
    partes = {k: (True if lock else bool(partes_in.get(k, True))) for k, _, _, lock in m["partes"]}
    texto = data.get("texto")
    if data.get("padrao_texto") or texto is None:
        texto = None
    else:
        texto = re.sub(r"[ \t]+\n", "\n", str(texto)).strip()[:MAX_TEXT]
        if texto == m["texto"]:
            texto = None
    row.models = {**(row.models or {}), kind: {"partes": partes, "texto": texto}}
    db.flush()
