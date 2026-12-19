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


def first_date(text: str) -> date | None:
    for m in re.finditer(r"(?<!\d)(\d{2})/(\d{2})/(\d{4})(?!\d)", text):
        try:
            return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        except ValueError:
            continue
    return None


def cpf_cnpj(text: str, label: str = "") -> str:
    """Primeiro CPF (000.000.000-00) ou CNPJ (00.000.000/0000-00) escrito com pontuação, de preferência logo após o rótulo."""
    pattern = r"(\d{3}\.\d{3}\.\d{3}-\d{2}|\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2})"
    return (find(text, label + r"\s*:?\s*" + pattern) if label else "") or find(text, r"(?<![\d.])" + pattern)


def name_after(text: str, label: str) -> str:
    """Nome em maiúsculas logo depois do rótulo (ex.: "Nome: JOÃO DA SILVA")."""
    raw = find(text, label + r"\s*:?[ \t]*\n?[ \t]*([A-ZÀ-Ý][A-ZÀ-Ý'. ]{3,90}?(?:\n(?!(?:DATA|LOCAL|CPF|RG|NOME|FILIA|NASC|VALIDADE|SITUA|REGISTRO|EMISS|CAT)[A-ZÀ-Ý]*\b)[A-ZÀ-Ý][A-ZÀ-Ý'. ]{2,60}?(?=\s*,))?)(?=\s*(?:[,;]|\n|\s{2}|CPF|CNPJ|RG\b|$))")  # 2ª linha só se termina em vírgula e não é rótulo
    return re.sub(r"\s+", " ", raw).strip(" .")[:120]


def _sentence(raw: str) -> str:
    """"COMPRA E VENDA DE IMÓVEL RURAL" → "compra e venda de imóvel rural"."""
    return re.sub(r"\s+", " ", raw).strip(" ,").lower()


def money(text: str, label: str) -> str:
    return find(text, label + r".{0,80}?R\$\s*(\d{1,3}(?:\.\d{3})*,\d{2})")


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
    """Vale o título que aparece primeiro: uma escritura cita "CCIR" e "certidão negativa" no meio do texto, mas começa
    por "Escritura pública". Empate (dois títulos no mesmo ponto) fica com o leitor registrado antes."""
    if not text:
        return DocumentReading()
    best: tuple[int, int, str] | None = None
    for order, (key, item) in enumerate(_READERS.items()):
        if kind is not None and kind != key:
            continue
        m = item.marks.search(text)
        if m and (best is None or (m.start(), order) < best[:2]):
            best = (m.start(), order, key)
    if best is None:
        return DocumentReading()
    item = _READERS[best[2]]
    return DocumentReading(kind=best[2], title=item.title, **item.read(text))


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
    title="CND Federal conjunta (Receita e PGFN)",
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
        "extra": {"status": status, "situacao": situacao, "documento": cpf_cnpj(text, r"(?:CPF|CNPJ)"), "nome": name_after(text, r"Nome")},
    }


@reader(
    "ibama_cne",
    title="Certidão do IBAMA",
    marks=r"(?:CERTID[AÃ]O\s+(?:NEGATIVA\s+)?DE\s+EMBARGOS?|LISTA\s+DE\s+EMBARGOS\s+DO\s+IBAMA|TERMOS?\s+DE\s+EMBARGO|"
          r"CONSULTA\s+P[UÚ]BLICA\s+DE\s+[AÁ]REAS\s+EMBARGADAS)",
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
        "extra": {"status": status, "mensagem": msg, "documento": cpf_cnpj(text, r"(?:CPF|CNPJ|CPF/CNPJ)"), "nome": name_after(text, r"(?:Nome|Raz[aã]o\s+Social)")},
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


# ------------------------------------------------------------------ documentos do imóvel

_HA = r"(\d{1,3}(?:\.\d{3})*,\d{2,4})\s*(?:ha\b|hectares?)"


def _cartorio(text: str) -> str:
    return find(text, r"((?:CART[OÓ]RIO|TABELIONATO|TABELI[AÃ]O|SERVENTIA|OF[IÍ]CIO\s+DE\s+NOTAS)[^\n]{0,90})")[:160]


@reader("escritura", title="Escritura pública",
        marks=r"\A(?:(?!CERTID[AÃ]O\s+DE\s+INTEIRO|MATR[IÍ]CULA\s*N).){0,1500}?ESCRITURA\s+P[UÚ]BLICA\s+DE\s+[A-ZÀ-Ý]")
def _escritura(text: str) -> dict:
    tipo = _sentence(find(text, r"ESCRITURA\s+P[UÚ]BLICA\s+DE\s+([A-ZÀ-Ý ,]{4,80}?)(?:\n|\s{2}|SAIBAM|$)"))
    livro = find(text, r"LIVRO\s*(?:N[º°o.]*)?\s*:?\s*([\w\-–/ ]{1,15}?)(?=\s*(?:\n|N[º°o.]|FOLHA|FLS?\b|,))")
    folha = find(text, r"(?:FOLHAS?|FLS?\.?)\s*(?:N[º°o.]*)?\s*:?\s*(\d{1,4}(?:\s*(?:a|/|-)\s*\d{1,4})?)")
    livro = re.sub(r"\s+", "", livro)
    ref = ", ".join(p for p in (f"Livro {livro}" if livro else "", f"folha {folha}" if folha else "") if p)
    start = re.search(r"SAIBAM|ESCRITURA\s+P[UÚ]BLICA", text, _FLAGS)
    vendedor = name_after(text, r"[OQ0]UTORGANTES?(?:\s+(?:VENDEDOR|DOADOR|PERMUTANTE|CEDENTE)(?:ES|AS|A)?)?\s*:")
    comprador = name_after(text, r"[OQ0]UTORGAD[OA]S?(?:\s+(?:COMPRADOR|DONAT[AÁ]RI[OA]|PERMUTANTE|CESSION[AÁ]RI[OA])(?:ES|AS|A|S)?)?\s*:")
    return {
        "number": ref,
        "reference": f"Escritura de {tipo} — {ref}" if ref and tipo else ref,
        "issued_on": first_date(text[start.start():start.start() + 2500]) if start else first_date(text),
        "extra": {
            "tipo": tipo, "livro": livro, "folha": folha, "cartorio": _cartorio(text),
            "municipio": find(text, r"(?:nesta|neste|na)\s+(?:Cidade|Munic[ií]pio)(?:\s+e\s+Comarca)?\s+de\s+([A-ZÀ-Ý][\wÀ-ÿ' ]{2,40}?)\s*[,(]"),
            "valor": money(text, r"(?:pre[cç]o|valor)\s+(?:certo\s+e\s+ajustado\s+|total\s+|global\s+)?(?:de|da|do)?"),
            "matricula": find(text, r"matr[ií]cula\s*(?:n[º°o.]*|sob\s+o\s+n[º°o.]*)?\s*:?\s*(\d{1,3}(?:\.\d{3})+|\d{2,7})\b"),
            "area_ha": find(text, r"(?:[aá]rea|medindo)[^\d]{0,40}?" + _HA),
            "outorgante": vendedor, "outorgado": comprador,
        },
    }


@reader("contrato", title="Contrato",
        marks=r"\A.{0,1200}?CONTRATO\s+(?:PARTICULAR\s+)?DE\s+(?:ARRENDAMENTO|PARCERIA|COMODATO|CESS[AÃ]O|COMPRA\s+E\s+VENDA|PROMESSA)")
def _contrato(text: str) -> dict:
    tipo = _sentence(find(text, r"CONTRATO\s+(?:PARTICULAR\s+)?DE\s+([A-ZÀ-Ý ]{4,60}?)(?:\n|\s{2}|$|,)"))
    return {
        "number": "",
        "reference": f"Contrato de {tipo}" if tipo else "Contrato",
        "issued_on": last_date(text),
        "valid_until": find_date(text, r"(?:prazo|vig[eê]ncia|vigorar[aá]?)[^\n]{0,80}?at[eé]"),
        "extra": {"tipo": tipo, "area_ha": find(text, r"(?:[aá]rea|medindo)[^\d]{0,40}?" + _HA), "valor": money(text, r"(?:pre[cç]o|valor|aluguel|renda)")},
    }


@reader("ditr", title="Declaração do ITR (recibo)",
        marks=r"(?:RECIBO\s+DE\s+ENTREGA\s+DA\s+)?DECLARA[CÇ][AÃ]O\s+DO\s+(?:IMPOSTO\s+SOBRE\s+A\s+PROPRIEDADE\s+TERRITORIAL\s+RURAL|ITR)\b")
def _ditr(text: str) -> dict:
    year = find(text, r"EXERC[IÍ]CIO\s*:?\s*(\d{4})")
    receipt = find(text, r"N[uú]mero\s+do\s+recibo\s*:?\s*([\d.\-]{8,30})")
    return {
        "number": receipt,
        "reference": f"DITR {year}" if year else "DITR",
        "year": year,
        "issued_on": find_date(text, r"(?:Recebid[oa]|Entregue|transmitid[oa])\s+(?:em|no\s+dia)") or find_date(text, r"Data\s+(?:de\s+)?(?:entrega|recep[cç][aã]o)"),
        "extra": {"cib": re.sub(r"[^0-9A-Z]", "", find(text, r"\b(?:CIB|NIRF)\s*:?\s*([0-9A-Z.\-]{8,14})").upper()),
                  "area_ha": find(text, r"[AÁ]rea\s+total\s+do\s+im[oó]vel[^\d]{0,40}?(\d{1,3}(?:\.\d{3})*,\d{1,4})"),
                  "imposto": find(text, r"(?:Imposto|ITR)\s+(?:devido|a\s+pagar|calculado)[^\d]{0,30}?(\d{1,3}(?:\.\d{3})*,\d{2})"),
                  "nome_imovel": find(text, r"Nome\s+do\s+im[oó]vel\s*:?\s*([^\n]{3,80})")},
    }


@reader("art", title="ART / TRT",
        marks=r"ANOTA[CÇ][AÃ]O\s+DE\s+RESPONSABILIDADE\s+T[EÉ]CNICA|TERMO\s+DE\s+RESPONSABILIDADE\s+T[EÉ]CNICA")
def _art(text: str) -> dict:
    number = (find(text, r"\b(?:ART|TRT)\b[^\n]{0,40}?(?:N[º°o.]+|N[uú]mero)\s*:?\s*([A-Z]{0,4}\d{8,20})")
              or find(text, r"\b(?:ART|TRT)\s*:?\s*([A-Z]{0,4}\d{8,20})"))
    return {
        "number": number,
        "reference": f"ART {number}" if number else "",
        "issued_on": find_date(text, r"(?:Registrad[ao]\s+em|Data\s+(?:de|do)\s+(?:registro|cadastro|emiss[aã]o))") or last_date(text),
        "extra": {"conselho": find(text, r"\b(CREA\s*[-/]?\s*[A-Z]{2}|CFTA|CRT\s*[-/]?\s*\d{1,2})\b")},
    }


@reader("geo", title="Georreferenciamento (SIGEF)",
        marks=r"SISTEMA\s+DE\s+GEST[AÃ]O\s+FUNDI[AÁ]RIA|\bSIGEF\b|CERTIFICA[CÇ][AÃ]O\s+DE\s+(?:POLIGONAL|IM[OÓ]VEL\s+RURAL)")
def _geo(text: str) -> dict:
    code = find(text, r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})").lower()
    return {
        "number": code,
        "reference": f"Certificação {code}" if code else "",
        "issued_on": find_date(text, r"Data\s+(?:da\s+)?certifica[cç][aã]o") or find_date(text, r"Certificad[oa]\s+em") or last_date(text),
        "extra": {"area_ha": find(text, r"[AÁ]rea[^\d]{0,40}?" + _HA), "denominacao": find(text, r"Denomina[cç][aã]o\s*:?\s*([^\n]{3,80})")},
    }


_ORGAOS = r"\b(INEMA|IBAMA|SEMA[A-Z]{0,2}|SEMAD|SEMARH|IAT|IAP|CETESB|FEPAM|FATMA|IMA|IMASUL|NATURATINS|SEAMA|IDEMA|IPAAM|SEMACE|CPRH|ADEMA|IMAC|FEMARH|ANA|IGAM|IDAF)\b"


@reader("licenca", title="Licença ambiental",
        marks=r"LICEN[CÇ]A\s+(?:AMBIENTAL|PR[EÉ]VIA|DE\s+INSTALA[CÇ][AÃ]O|DE\s+OPERA[CÇ][AÃ]O|SIMPLIFICADA|UNIFICADA)|"
              r"DISPENSA\s+DE\s+LICEN[CÇ]A|AUTORIZA[CÇ][AÃ]O\s+(?:DE|PARA)\s+SUPRESS[AÃ]O")
def _licenca(text: str) -> dict:
    number = find(text, r"(?:Licen[cç]a|Portaria|Autoriza[cç][aã]o|Certificado)\s*(?:n[º°o.]*|N[uú]mero)\s*:?\s*([\w./\-]{3,60})")
    return {
        "number": number,
        "reference": f"Licença {number}" if number else "",
        "issued_on": find_date(text, r"(?:Emitid[ao]|Expedid[ao]|Data\s+de\s+emiss[aã]o)\s*(?:em)?"),
        "valid_until": find_date(text, r"(?:V[aá]lid[ao]\s+at[eé]|Validade\s*:?\s*(?:at[eé])?|Vencimento)"),
        "extra": {"tipo": _sentence(find(text, r"(LICEN[CÇ]A\s+[A-ZÀ-Ý ]{4,40}?|DISPENSA\s+DE\s+LICEN[CÇ]A[A-ZÀ-Ý ]{0,30}?|AUTORIZA[CÇ][AÃ]O\s+[A-ZÀ-Ý ]{4,40}?)(?:\n|\s{2}|N[º°]|$)")),
                  "orgao": find(text, _ORGAOS)},
    }


@reader("outorga", title="Outorga de água",
        marks=r"OUTORGA\s+(?:DE\s+DIREITO\s+)?DE\s+USO|DISPENSA\s+DE\s+OUTORGA|USO\s+INSIGNIFICANTE\s+DE\s+RECURSOS\s+H[IÍ]DRICOS")
def _outorga(text: str) -> dict:
    number = find(text, r"(?:Portaria|Outorga|Resolu[cç][aã]o)\s*(?:n[º°o.]*|N[uú]mero)\s*:?\s*([\w./\-]{3,25})")
    return {
        "number": number,
        "reference": f"Portaria {number}" if number else "",
        "issued_on": find_date(text, r"(?:Emitid[ao]|Publicad[ao]|Data\s+de\s+emiss[aã]o)\s*(?:em)?") or first_date(text),
        "valid_until": find_date(text, r"(?:V[aá]lid[ao]|vig[eê]ncia|Validade|prazo)[^\n]{0,40}?at[eé]"),
        "extra": {"vazao": find(text, r"[Vv]az[aã]o[^\d]{0,40}?(\d[\d.,]*\s*(?:m[³3]\s*/\s*(?:h|dia|s)|l\s*/\s*s))"),
                  "orgao": find(text, _ORGAOS)},
    }


# ------------------------------------------------------------------ documentos do cliente (o mesmo que a tela de cliente lê)

def _person(text: str, number: str, **extra) -> dict:
    return {"number": number, "reference": number, "extra": {k: v for k, v in extra.items()}}


@reader("cnh", title="CNH", marks=r"CARTEIRA\s+NACIONAL\s+DE\s+HABILITA[CÇ][AÃ]O")
def _cnh(text: str) -> dict:
    out = _person(text, find(text, r"(?:N[º°]?\s*)?REGISTRO\s*:?\s*(\d{9,11})\b"),
                  nome=name_after(text, r"NOME(?:\s+E\s+SOBRENOME)?"), cpf=cpf_cnpj(text, r"CPF"),
                  nascimento=find(text, r"NASCIMENTO\s*:?[^\d]{0,30}?(\d{2}/\d{2}/\d{4})"), categoria=find(text, r"CAT\.?\s*HAB\.?\s*:?\s*([A-E]{1,2})\b"))
    out["valid_until"] = find_date(text, r"VALIDADE")
    out["issued_on"] = find_date(text, r"DATA\s+(?:DE\s+)?EMISS[AÃ]O")
    return out


@reader("cin", title="Carteira de Identidade Nacional (CIN)", marks=r"CARTEIRA\s+DE\s+IDENTIDADE\s+NACIONAL")
def _cin(text: str) -> dict:
    cpf = cpf_cnpj(text, r"CPF")
    out = _person(text, cpf, nome=name_after(text, r"NOME"), cpf=cpf, nascimento=find(text, r"NASCIMENTO\s*:?[^\d]{0,20}?(\d{2}/\d{2}/\d{4})"),
                  orgao=find(text, r"[OÓ]RG[AÃ]O\s+EXPEDIDOR\s*:?\s*([A-Z]{2,8}(?:\s*/\s*[A-Z]{2})?)"))
    out["valid_until"] = find_date(text, r"VALIDADE")
    out["issued_on"] = find_date(text, r"(?:DATA\s+DE\s+EMISS[AÃ]O|EXPEDI[CÇ][AÃ]O)")
    return out


@reader("rg", title="RG", marks=r"CARTEIRA\s+DE\s+IDENTIDADE|REGISTRO\s+GERAL")
def _rg(text: str) -> dict:
    number = find(text, r"REGISTRO\s+GERAL\s*:?\s*(?:N[º°]?\s*)?([\d.\-xX]{5,16})")
    out = _person(text, number, nome=name_after(text, r"NOME"), cpf=cpf_cnpj(text, r"CPF"),
                  nascimento=find(text, r"NASCIMENTO\s*:?[^\d]{0,20}?(\d{2}/\d{2}/\d{4})"),
                  orgao=find(text, r"\b((?:SSP|SDS|SESP|PC|DETRAN|IFP|IGP|SJS)\s*[-/]?\s*[A-Z]{2})\b"))
    out["issued_on"] = find_date(text, r"DATA\s+DE\s+EXPEDI[CÇ][AÃ]O")
    return out


@reader("cartao_cnpj", title="Cartão CNPJ", marks=r"COMPROVANTE\s+DE\s+INSCRI[CÇ][AÃ]O\s+E\s+DE\s+SITUA[CÇ][AÃ]O\s+CADASTRAL")
def _cartao_cnpj(text: str) -> dict:
    cnpj = cpf_cnpj(text, r"(?:N[UÚ]MERO\s+DE\s+INSCRI[CÇ][AÃ]O|CNPJ)")
    out = _person(text, cnpj, nome=name_after(text, r"NOME\s+EMPRESARIAL"), cnpj=cnpj,
                  situacao=find(text, r"SITUA[CÇ][AÃ]O\s+CADASTRAL\s*:?\s*\n?\s*(ATIVA|BAIXADA|SUSPENSA|INAPTA|NULA)"),
                  abertura=find(text, r"DATA\s+DE\s+ABERTURA\s*:?\s*\n?\s*(\d{2}/\d{2}/\d{4})"),
                  municipio=find(text, r"MUNIC[IÍ]PIO\s*:?\s*\n\s*([^\n]{2,60})"))
    out["issued_on"] = find_date(text, r"Emitido\s+no\s+dia")
    return out


@reader("comprovante_cpf", title="Comprovante do CPF", marks=r"COMPROVANTE\s+DE\s+SITUA[CÇ][AÃ]O\s+CADASTRAL\s+NO\s+CPF")
def _comprovante_cpf(text: str) -> dict:
    cpf = cpf_cnpj(text, r"(?:N[ºo°]\s+do\s+)?CPF")
    out = _person(text, cpf, nome=name_after(text, r"Nome"), cpf=cpf,
                  nascimento=find(text, r"Data\s+de\s+Nascimento\s*:?\s*(\d{2}/\d{2}/\d{4})"),
                  situacao=find(text, r"Situa[cç][aã]o\s+Cadastral\s*:?\s*(REGULAR|PENDENTE\s+DE\s+REGULARIZA[CÇ][AÃ]O|SUSPENSA|CANCELADA|NULA|TITULAR\s+FALECIDO)"))
    out["issued_on"] = find_date(text, r"(?:Comprovante\s+)?emitido\s+(?:[aà]s\s+[\d:]+\s+do\s+dia|em)")
    return out


_CONCESSIONARIAS = (r"COELBA|NEOENERGIA|CEMIG|ENEL|EQUATORIAL|ENERGISA|COPEL|CPFL|CELESC|LIGHT\s+S|RGE\b|ELEKTRO|EDP|AMAZONAS\s+ENERGIA|"
                    r"EMBASA|SABESP|COPASA|SANEAGO|CAGECE|COMPESA|SANEPAR|CASAN|CORSAN|CAESB|CEDAE|DESO|CAERN|CAGEPA|AGESPISA")


@reader("comprovante_residencia", title="Comprovante de residência",
        marks=r"(?:CONTA|FATURA|NOTA\s+FISCAL)[^\n]{0,40}?(?:ENERGIA|[AÁ]GUA|SANEAMENTO|TELEFON|INTERNET|G[AÁ]S)|\b(?:" + _CONCESSIONARIAS + r")\b")
def _comprovante_residencia(text: str) -> dict:
    code = find(text, r"(?:C[oó]digo\s+(?:do\s+)?(?:cliente|instala[cç][aã]o)|Conta\s+contrato|Unidade\s+consumidora|Matr[ií]cula|N[º°]\s+da\s+instala[cç][aã]o)\s*:?\s*([\d.\-/]{4,20})")
    ref = find(text, r"(?:M[eê]s\s+de\s+)?refer[eê]ncia\s*:?\s*([A-Za-zçÇ]{3,9}\s*/\s*\d{2,4}|\d{2}/\d{4})")
    return {
        "number": code,
        "reference": f"Conta de {ref}" if ref else "Comprovante de residência",
        "issued_on": find_date(text, r"(?:Data\s+de\s+)?emiss[aã]o") or find_date(text, r"Leitura\s+atual"),
        "extra": {"empresa": find(text, r"\b(" + _CONCESSIONARIAS + r")\b").upper(), "referencia": ref,
                  "cep": find(text, r"CEP\s*:?\s*(\d{5}-?\d{3})"), "titular": name_after(text, r"(?:Titular|Cliente|Nome)")},
    }


@reader("certidao_civil", title="Certidão de registro civil", marks=r"CERTID[AÃ]O\s+DE\s+(?:CASAMENTO|NASCIMENTO|[OÓ]BITO)")
def _certidao_civil(text: str) -> dict:
    kind = find(text, r"CERTID[AÃ]O\s+DE\s+(CASAMENTO|NASCIMENTO|[OÓ]BITO)").lower()
    matricula = re.sub(r"\s+", "", find(text, r"(\d{6}\s?\d{2}\s?\d{2}\s?\d{4}\s?\d\s?\d{5}\s?\d{3}\s?\d{7}\s?\d{2})"))
    return {
        "number": matricula,
        "reference": f"Certidão de {kind}" if kind else "Certidão",
        "issued_on": last_date(text),
        "extra": {"tipo": kind, "regime_bens": find(text, r"Regime\s+de\s+bens\s*:?\s*([^\n]{5,80})")},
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
