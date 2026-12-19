"""Leitor de documentos em PDF: reconhece o documento pelo texto e devolve os dados que servem para preencher campos.

A leitura é local (motor de `soil_import.pdf_extractor`), sem IA, sem custo e sem mandar o arquivo para fora.
Foto escaneada não tem texto: volta vazio e a pessoa preenche à mão.

Para ensinar um documento novo, basta um leitor registrado:

    @reader("outorga", title="Outorga de água", marks=r"OUTORGA DE DIREITO DE USO")
    def _outorga(text: str) -> dict:
        return {"number": find(text, r"Processo\\s*:\\s*(\\S+)"), "valid_until": find_date(text, r"V[aá]lida at[eé]")}

Quem usa chama `read_document(pdf)` (reconhece sozinho) ou `read_document(pdf, "ccir")` (só aceita aquele tipo).
"""
from __future__ import annotations

import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime

logger = logging.getLogger(__name__)

_FLAGS = re.IGNORECASE | re.DOTALL


@dataclass(frozen=True)
class DocumentReading:
    kind: str = ""  # vazio = documento não reconhecido
    title: str = ""
    number: str = ""  # o número que identifica o documento (código de controle, código do imóvel...)
    reference: str = ""  # texto pronto para o campo "Referência"
    year: str = ""
    issued_on: date | None = None
    valid_until: date | None = None
    extra: dict[str, str] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return bool(self.kind)


@dataclass(frozen=True)
class _Reader:
    title: str
    marks: re.Pattern[str]
    read: Callable[[str], dict]


_READERS: dict[str, _Reader] = {}


def reader(kind: str, *, title: str, marks: str):
    """Registra o leitor de um tipo de documento. `marks` é o trecho que só aparece nele."""
    def register(fn: Callable[[str], dict]):
        _READERS[kind] = _Reader(title, re.compile(marks, _FLAGS), fn)
        return fn
    return register


def find(text: str, pattern: str) -> str:
    m = re.search(pattern, text, _FLAGS)
    return re.sub(r"\s+", " ", m.group(1)).strip() if m else ""


def find_date(text: str, label: str) -> date | None:
    """Data dd/mm/aaaa logo depois do rótulo; data impossível vale como não lida."""
    raw = find(text, label + r"\s*:?\s*(\d{2}/\d{2}/\d{4})")
    try:
        return datetime.strptime(raw, "%d/%m/%Y").date() if raw else None
    except ValueError:
        return None


def pdf_text(pdf_bytes: bytes) -> str:
    """Texto do PDF; vazio quando é foto, está protegido ou não abre."""
    from app.services.soil_import.pdf_extractor import extract_pdf_locally

    try:
        return extract_pdf_locally(pdf_bytes).full_text
    except Exception as exc:  # arquivo de terceiro: não ler nunca pode impedir de guardar
        logger.info("Leitura de documento sem texto: %s", type(exc).__name__)
        return ""


def read_document(pdf_bytes: bytes, kind: str | None = None) -> DocumentReading:
    return read_text(pdf_text(pdf_bytes), kind)


def read_text(text: str, kind: str | None = None) -> DocumentReading:
    """O mesmo reconhecimento a partir do texto já lido (ex.: páginas escaneadas que passaram pela leitura de imagem)."""
    if not text:
        return DocumentReading()
    for key, item in _READERS.items():
        if (kind is None or kind == key) and item.marks.search(text):
            return DocumentReading(kind=key, title=item.title, **item.read(text))
    return DocumentReading()


# ------------------------------------------------------------------ documentos conhecidos

@reader("ccir", title="CCIR", marks=r"CERTIFICADO\s+DE\s+CADASTRO\s+DE\s+IM[OÓ]VEL\s+RURAL")
def _ccir(text: str) -> dict:
    year = re.sub(r"\s+", "", find(text, r"EMISS[AÃ]O\s+EXERC[IÍ]CIO\s*:?\s*(\d{4}(?:\s*/\s*\d{4})?)"))
    return {
        "number": find(text, r"(?<!\d)(\d{3}\.\d{3}\.\d{3}\.\d{3}-\d)(?!\d)"),
        "reference": f"Exercício {year}" if year else "",
        "year": year,
    }


@reader("cnd_itr", title="Certidão do ITR", marks=r"CERTID[AÃ]O\s+(?:NEGATIVA|POSITIVA).{0,200}?IM[OÓ]VEL\s+RURAL")
def _cnd_itr(text: str) -> dict:
    control = find(text, r"C[oó]digo\s+de\s+controle(?:\s+da\s+certid[aã]o)?\s*:?\s*([0-9A-F]{4}(?:\.[0-9A-F]{4}){3})").upper()
    return {
        "number": control,
        "reference": f"Código de controle {control}" if control else "",
        "issued_on": find_date(text, r"Emitida\s+[aà]s\s+[\d:]+\s+do\s+dia"),
        "valid_until": find_date(text, r"V[aá]lida\s+at[eé]"),
        "extra": {"cib": re.sub(r"[^0-9A-Z]", "", find(text, r"\bCIB\s*:\s*([0-9A-Z.\-]{8,14})").upper())},
    }


@reader(
    "cnd_cpf",
    title="CND Federal (CPF)",
    marks=r"CERTID[AÃ]O\s+(?:NEGATIVA|POSITIVA).{0,260}?(?:TRIBUTOS\s+FEDERAIS|CR[EÉ]DITOS\s+TRIBUT[AÁ]RIOS\s+FEDERAIS)",
)
def _cnd_cpf(text: str) -> dict:
    control = find(text, r"C[oó]digo\s+de\s+controle(?:\s+da\s+certid[aã]o)?\s*:?\s*([0-9A-F]{4}(?:\.[0-9A-F]{4}){3})").upper()
    if not control:
        control = find(text, r"C[oó]digo\s+de\s+controle(?:\s+da\s+certid[aã]o)?\s*:?\s*([A-Z0-9.\-]{8,40})").upper()
    issued = find_date(text, r"Emitida\s+[aà]s\s+[\d:]+\s+do\s+dia") or find_date(text, r"Emitida\s+em")
    valid = find_date(text, r"V[aá]lida\s+at[eé]")
    if re.search(r"POSITIVA\s+COM\s+EFEITOS\s+DE\s+NEGATIVA", text, _FLAGS):
        status, situacao = "positiva_com_efeitos", "Positiva com efeitos de negativa"
    elif re.search(r"CERTID[AÃ]O\s+NEGATIVA", text, _FLAGS):
        status, situacao = "negativa", "Negativa"
    else:
        status, situacao = "negativa", "Guardada"
    return {
        "number": control,
        "reference": f"Código de controle {control}" if control else "",
        "issued_on": issued,
        "valid_until": valid,
        "extra": {"status": status, "situacao": situacao},
    }


@reader(
    "ibama_cne",
    title="Certidão do IBAMA",
    marks=r"(?:CERTID[AÃ]O\s+DE\s+EMBARGO|LISTA\s+DE\s+EMBARGOS\s+DO\s+IBAMA|TERMOS?\s+DE\s+EMBARGO)",
)
def _ibama_cne(text: str) -> dict:
    num = find(text, r"(?:N[uú]mero\s+da\s+Certid[aã]o|C[oó]digo\s+para\s+Consulta)\s*:?\s*([A-Z0-9]{8,32})").upper()
    issued = find_date(text, r"Emitid[oa]\s+em")
    valid = find_date(text, r"Validade\s+at[eé]") or find_date(text, r"V[aá]lid[oa]\s+at[eé]")
    if re.search(r"NADA\s+CONSTA", text, _FLAGS):
        status, msg = "negativa", "NADA CONSTA NA LISTA DE EMBARGOS DO IBAMA"
    elif re.search(r"(?:CONSTAM?\s+EMBARGOS?|TERMO\s+DE\s+EMBARGO|AUTUA[CÇ][AÃ]O|N[UÚ]MERO\s+DO\s+TAD)", text, _FLAGS):
        status, msg = "positiva", "Constam embargos na certidão oficial do IBAMA."
    else:
        status, msg = "", ""
    return {
        "number": num,
        "reference": f"Certidão {num}" if num else "",
        "issued_on": issued,
        "valid_until": valid,
        "extra": {"status": status, "mensagem": msg},
    }


@reader(
    "caf",
    title="Extrato CAF",
    marks=r"(?:CADASTRO\s+NACIONAL\s+DA\s+AGRICULTURA\s+FAMILIAR|EXTRATO\s+DO\s+CAF|UNIDADE\s+FAMILIAR\s+DE\s+PRODU[CÇ][AÃ]O\s+AGR[AÁ]RIA)",
)
def _caf(text: str) -> dict:
    num = find(text, r"(?:N[uú]mero\s+(?:do\s+CAF|da\s+UFPA|CAF)|UFPA)\s*:?\s*([A-Z]{2}[0-9A-Z.\-/]{8,30})").upper()
    if not num:
        num = find(text, r"\b([A-Z]{2}\d{6}\.\d{2}\.\d{6,12}CAF)\b").upper()
    issued = find_date(text, r"Data\s+de\s+(?:inscri[cç][aã]o|emiss[aã]o)") or find_date(text, r"Emitid[oa]\s+em")
    valid = find_date(text, r"(?:Data\s+de\s+)?Validade") or find_date(text, r"V[aá]lid[oa]\s+at[eé]")
    sit = find(text, r"Situa[cç][aã]o(?:\s+da\s+inscri[cç][aã]o)?\s*:?\s*(ATIV[OA]|INATIV[OA]|SUSPENS[OA]|CANCELAD[OA]|EXPIRAD[OA])").upper()
    enq = find(text, r"Enquadramento(?:\s+PRONAF)?\s*:?\s*([^\n\r]{2,60})")
    ativ = find(text, r"Atividade\s+Principal\s*:?\s*([^\n\r]{2,80})")
    mun = find(text, r"Munic[ií]pio(?:\s*/\s*UF)?\s*:?\s*([^\n\r]{2,60})")
    posse = find(text, r"Condi[cç][aã]o\s+de\s+Posse[^\n\r:]*:\s*([^\n\r]{2,60})")
    # CPFs completos (ex.: 123.456.789-01) e mascarados (ex.: ***.456.789-**) da composição familiar / declarante
    cpfs = list(
        dict.fromkeys(
            re.sub(r"\D+", "", m)
            for m in re.findall(r"(?<!\d)\d{3}\.?\d{3}\.?\d{3}-?\d{2}(?!\d)", text)
            if len(re.sub(r"\D+", "", m)) == 11
        )
    )
    masked_cpfs = list(
        dict.fromkeys(
            f"{a}{b}"
            for a, b in re.findall(r"\*{2,3}\.?(\d{3})\.?(\d{3})-?\*{2}", text)
        )
    )
    titular = find(text, r"(?:Declarante|Titular|Nome(?:\s+Completo)?)\s*:?[ \t]*([A-ZÀ-ÿ][A-ZÀ-ÿ ]{3,80})")
    return {
        "number": num,
        "reference": f"CAF {num}" if num else "",
        "issued_on": issued,
        "valid_until": valid,
        "extra": {
            "situacao": sit or "ATIVA",
            "enquadramento_pronaf": enq,
            "atividade_principal": ativ,
            "municipio_uf": mun,
            "condicao_posse": posse,
            "cpfs": ",".join(cpfs),
            "masked_cpfs": ",".join(masked_cpfs),
            "titular": titular[:120],
        },
    }


# ------------------------------------------------------------------ matrícula e CAR (ficam por último: as marcas são mais largas)

_MESES = {m: i for i, m in enumerate(["janeiro", "fevereiro", "marco", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"], 1)}


def last_date(text: str) -> date | None:
    """A última data do texto (dd/mm/aaaa ou "23 de julho de 2024"): numa certidão, é a data em que ela foi feita."""
    found: list[tuple[int, date]] = []
    for m in re.finditer(r"(?<!\d)(\d{2})/(\d{2})/(\d{4})(?!\d)", text):
        try:
            found.append((m.start(), date(int(m.group(3)), int(m.group(2)), int(m.group(1)))))
        except ValueError:
            pass
    for m in re.finditer(r"(?<!\d)(\d{1,2})º?\s+de\s+([A-Za-zçÇãÃ]+)\s+de\s+(\d{4})", text, _FLAGS):
        mes = _MESES.get(m.group(2).lower().replace("ç", "c").replace("ã", "a"))
        try:
            if mes:
                found.append((m.start(), date(int(m.group(3)), mes, int(m.group(1)))))
        except ValueError:
            pass
    return max(found)[1] if found else None


def _car_number(text: str) -> str:
    m = re.search(r"\b([A-Z]{2})\s*-\s*(\d{7})\s*-\s*((?:[0-9A-F]\s*\.?\s*){32})", text)
    return f"{m.group(1)}-{m.group(2)}-{re.sub(r'[^0-9A-F]', '', m.group(3))}" if m else ""


def _area(text: str, label: str) -> str:
    return find(text, label + r"[^\d]{0,40}?(\d{1,3}(?:\.\d{3})*,\d{2,4})\s*(?:ha\b|hectares?)")


@reader("matricula", title="Certidão de inteiro teor", marks=r"INTEIRO\s+TEOR|MATR[IÍ]CULA\s*(?:N[ºo°.]*)?\s*:?\s*\d.{0,600}?REGISTRO\s+DE\s+IM[OÓ]VEIS")
def _matricula(text: str) -> dict:
    number = find(text, r"MATR[IÍ]CULA\s*(?:N[ºo°.]*|n[uú]mero)?\s*:?\s*(\d{1,3}(?:\.\d{3})+|\d+)")
    marks = [(int(n), f"{'AV' if t.upper().startswith('A') else 'R'}-{int(n)}") for t, n in re.findall(r"\b(R|AV)\s*[-.]?\s*(\d{1,3})(?=\s*[-/.]\s*(?:M\s*[-.]?\s*)?\d)", text)]
    office = find(text, r"((?:CART[OÓ]RIO|OF[IÍ]CIO|SERVI[CÇ]O|SERVENTIA)[^\n]{0,80}?REGISTRO\s+DE\s+IM[OÓ]VEIS[^\n]{0,60})")
    return {
        "number": number,
        "reference": f"Matrícula {number}" if number else "",
        "issued_on": last_date(text),
        "extra": {"registro": max(marks)[1] if marks else "", "area_ha": _area(text, r"(?:[aá]rea|medindo)"), "office": office[:180]},
    }


@reader("car_recibo", title="Recibo do CAR", marks=r"RECIBO\s+DE\s+INSCRI[CÇ][AÃ]O\s+DO\s+IM[OÓ]VEL\s+RURAL\s+NO\s+CAR")
def _car_recibo(text: str) -> dict:
    car = _car_number(text)
    return {
        "number": car,
        "reference": car,
        "issued_on": find_date(text, r"Data\s+(?:de|do)\s+[Cc]adastro") or last_date(text),
        "extra": {"area_ha": _area(text, r"[AÁ]rea\s+(?:Total\s+)?do\s+Im[oó]vel"), "rl_ha": _area(text, r"Reserva\s+Legal"), "app_ha": _area(text, r"Preserva[cç][aã]o\s+Permanente")},
    }


@reader("car_demonstrativo", title="Demonstrativo do CAR", marks=r"DEMONSTRATIVO\s+DA\s+SITUA[CÇ][AÃ]O")
def _car_demonstrativo(text: str) -> dict:
    car = _car_number(text)
    return {
        "number": car,
        "reference": car,
        "issued_on": last_date(text),
        "extra": {"situacao": find(text, r"Situa[cç][aã]o\s+do\s+(?:Cadastro|Im[oó]vel)\s*:?\s*(Ativo|Pendente|Suspenso|Cancelado)").capitalize(),
                  "area_ha": _area(text, r"[AÁ]rea\s+(?:Total\s+)?do\s+Im[oó]vel"), "rl_ha": _area(text, r"Reserva\s+Legal"),
                  "app_ha": _area(text, r"Preserva[cç][aã]o\s+Permanente")},
    }
