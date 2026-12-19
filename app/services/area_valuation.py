"""Avaliação do imóvel rural no SiSGeo.

Terra nua por uso do solo: área × valor do hectare ideal na região × fator da classe de capacidade de uso × fator de
situação e acesso. Benfeitorias: quantidade × custo de uma nova por unidade × fator de conservação e uso (estado × uso,
tabela de depreciação física e funcional). O valor final é o calculado, exato até os centavos. Tudo é estimativa do técnico: o
SiSGeo só faz as contas e monta o laudo; os fatores sugeridos podem ser trocados por quem avalia.
"""
from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any

from sqlalchemy.orm import Session, undefer

from app.models.area_record import AreaProperty, AreaValuation, AreaValuationPhoto, AreaValuationReport
from app.services.area_improvement_catalog import items as catalog_items
from app.services.area_records import AreaRecordError, _org, fmt_ccir, fmt_ha, get_property

TIPOS = [  # chave, rótulo, unidade sugerida, outras unidades
    ("construcao", "Construção", "m²", ["un"]), ("animais", "Instalação para animais", "m²", ["un", "m linear"]),
    ("armazem", "Armazém e silo", "tonelada", ["m²", "m³", "un"]), ("cerca", "Cerca", "km", ["m"]),
    ("curral", "Curral", "m linear", ["m", "m²", "m³", "un"]), ("poco", "Poço", "m", ["un"]),
    ("reserv", "Reservatório", "m³", ["litros", "ha", "ha de lâmina d'água", "m³ de tanque", "un"]), ("irrig", "Irrigação", "ha", ["m", "m³"]),
    ("eletrica", "Rede elétrica", "km", ["m", "kW", "kVA", "kWp", "m²", "un"]), ("estrada", "Estrada", "km", ["m"]), ("lavoura", "Lavoura ou pasto", "ha", ["plantas"]),
    ("outra", "Outra", "un", ["m", "m²", "m³", "ha", "km"]),
]
TIPO = {t[0]: t for t in TIPOS}
ESTADOS = ["Ótimo", "Bom", "Regular", "Precário", "Mau", "Péssimo"]
USOS = [("Plena", 1.0), ("Média", 0.75), ("Regular", 0.5), ("Residual", 0.25)]
FATOR = [[1.0, 0.75, 0.5, 0.2], [0.8, 0.6, 0.4, 0.16], [0.6, 0.45, 0.3, 0.12], [0.4, 0.3, 0.2, 0.08], [0.2, 0.15, 0.1, 0.04], [0.0, 0.0, 0.0, 0.0]]
CLASSES = [  # classe de capacidade de uso, nome, fator sugerido (o técnico pode trocar)
    ("I", "Cultivável sem problemas de conservação", 1.00), ("II", "Cultivável com problemas simples de conservação", 0.90),
    ("III", "Cultivável com problemas complexos de conservação", 0.80), ("IV", "Cultivável só de vez em quando ou em parte", 0.65),
    ("V", "Pasto ou floresta, sem práticas especiais", 0.50), ("VI", "Pasto ou floresta, com problemas simples", 0.40),
    ("VII", "Pasto ou floresta, com problemas complexos", 0.30), ("VIII", "Só abrigo e proteção da fauna e da flora", 0.15),
]
CLASSE = {c[0]: c for c in CLASSES}
LIMITES = {"": "Sem limitação", "s": "Solo", "e": "Erosão", "a": "Excesso de água", "c": "Clima"}
ACESSOS = [("Ótima", 1.00), ("Muito boa", 0.95), ("Boa", 0.90), ("Desfavorável", 0.80), ("Má", 0.75), ("Péssima", 0.70)]
ACESSO = dict(ACESSOS)
CLASSE_DO_USO = {  # classe sugerida para cada uso do solo da análise do SiSGeo
    "lavoura": "II", "lavoura_perene": "II", "mosaico": "III", "pastagem": "III", "silvicultura": "IV", "campo_nativo": "VI",
    "vegetacao": "VIII", "agua": "VIII", "construcoes": "II", "solo_exposto": "IV",
}
# a terra nua entra na avaliação em grupos; cada uso da análise do SiSGeo cai num deles (o técnico pode trocar)
# Cores do SiSGeo (area_analysis.GROUPS): as mesmas no mapa, na legenda do laudo e na terra nua.
GRUPOS = [("lavoura", "Lavoura", "#C35FAA", "II"), ("pastagem", "Pastagem", "#F2C230", "III"), ("reserva", "Reserva legal e mata", "#2F8F4E", "VIII"),
          ("app", "APP", "#1F5FA8", "VIII"), ("sede", "Sede, estradas e outras", "#E4572E", "II")]
GRUPO = {g[0]: g for g in GRUPOS}
GRUPO_DO_USO = {"lavoura": "lavoura", "lavoura_perene": "lavoura", "mosaico": "lavoura", "silvicultura": "lavoura", "pastagem": "pastagem",
                "campo_nativo": "pastagem", "vegetacao": "reserva", "construcoes": "sede", "solo_exposto": "sede", "agua": "sede"}
FORA = "fora"  # uso da análise que não entra na avaliação
MAX_ITENS = 120
MAX_FOTO_BYTES = 6 * 1024 * 1024


# --------------------------------------------------------------------------- números

def brl(v: float | None) -> str:
    return f"{float(v or 0):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def num(v: float | None, casas: int = 2) -> str:
    s = f"{float(v or 0):,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return re.sub(r",0+$", "", s) if casas else s


def to_float(v: Any) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    raw = str(v or "").strip().replace("R$", "").replace(" ", "")
    if "," in raw:
        raw = raw.replace(".", "").replace(",", ".")
    try:
        return float(raw)
    except ValueError:
        return 0.0


def _txt(v: Any, n: int = 160) -> str:
    return re.sub(r"\s+", " ", str(v or "")).strip()[:n]


def benf_fator(estado: int, uso: int) -> float:
    return FATOR[max(0, min(5, estado))][max(0, min(3, uso))]


# --------------------------------------------------------------------------- dados limpos

def _clean_classe(raw: dict) -> dict:
    classe = raw.get("classe") if raw.get("classe") in CLASSE else "III"
    acesso = raw.get("acesso") if raw.get("acesso") in ACESSO else "Ótima"
    fc = to_float(raw.get("fator_classe")) if raw.get("fator_classe") not in (None, "") else CLASSE[classe][2]
    key = _txt(raw.get("key"), 40)
    color = GRUPO[key][2] if key in GRUPO else _txt(raw.get("color"), 9) or "#8A958D"  # grupo: sempre a cor atual, mesmo em avaliação antiga
    return {"key": key, "name": _txt(raw.get("name"), 80) or "Uso do solo", "color": color,
            "area": max(0.0, round(to_float(raw.get("area")), 4)), "classe": classe, "limite": raw.get("limite") if raw.get("limite") in LIMITES else "",
            "fator_classe": max(0.0, min(1.5, round(fc, 4))), "acesso": acesso, "origem": "analise" if raw.get("origem") == "analise" else "mao",
            "area_analise": max(0.0, round(to_float(raw.get("area_analise")), 4)),
            "partes": [{"name": _txt(x.get("name"), 80), "area": max(0.0, round(to_float(x.get("area")), 4))}
                       for x in (raw.get("partes") or [])[:12] if isinstance(x, dict) and _txt(x.get("name"), 80)]}


def _clean_amostra(raw: dict) -> dict:
    return {"nome": _txt(raw.get("nome"), 120) or "Imóvel na região", "lugar": _txt(raw.get("lugar"), 120), "tipo": "venda" if raw.get("tipo") == "venda" else "oferta",
            "data": _txt(raw.get("data"), 10), "area": max(0.0, round(to_float(raw.get("area")), 4)), "preco": max(0.0, round(to_float(raw.get("preco")), 2)),
            "fonte": _txt(raw.get("fonte"), 160)}


def _clean_benf(raw: dict, old_photos: set[int]) -> dict:
    tipo = raw.get("tipo") if raw.get("tipo") in TIPO else "outra"
    try:
        estado, uso = int(raw.get("estado", 1)), int(raw.get("uso", 0))
    except (TypeError, ValueError):
        estado, uso = 1, 0
    try:
        ano = int(raw.get("ano") or 0)
    except (TypeError, ValueError):
        ano = 0
    ano = ano if 1900 <= ano <= date.today().year else 0
    fotos = [int(f) for f in (raw.get("fotos") or []) if str(f).isdigit() and int(f) in old_photos][:8]
    return {"id": _txt(raw.get("id"), 20) or datetime.now().strftime("%H%M%S%f"), "tipo": tipo, "nome": _txt(raw.get("nome"), 120) or TIPO[tipo][1],
            "material": _txt(raw.get("material"), 240), "unidade": _txt(raw.get("unidade"), 20) or TIPO[tipo][2], "qtd": max(0.0, round(to_float(raw.get("qtd")), 4)),
            "custo": max(0.0, round(to_float(raw.get("custo")), 2)), "ano": ano, "estado": max(0, min(5, estado)), "uso": max(0, min(3, uso)),
            "cessao": bool(raw.get("cessao")), "fotos": fotos}


DADOS = {  # dados do laudo: textos (tamanho máximo)
    "solicitante": 120, "finalidade": 120, "data_vistoria": 10, "acompanhante": 120, "confrontacoes": 1200, "roteiro": 600,
    "bioma": 60, "solo": 200, "restricoes": 400, "dominio": 40, "riscos": 800, "liquidez": 40, "observacoes": 1500,
    "livro_folha": 60, "aberta_em": 10, "coordenada": 60, "acesso": 80, "bacia": 120, "reserva_exigida": 80, "rl_ref": 40, "geo_ref": 40,
    "transmissao": 40, "certidao": 120,
}
DADOS_SIM_NAO = ("rl_averbada", "geo_averbado")
ONUS_CAMPOS = {"ref": 12, "tipo": 60, "credor": 80, "cedula": 120, "valor": 40, "data": 10, "vencimento": 10, "baixa": 40, "leilao": 40}
ONUS_SITUACOES = ("vigor", "vencida", "baixada")


def _clean_onus(raw: Any) -> dict | None:
    if not isinstance(raw, dict):
        return None
    o = {k: _txt(raw.get(k), n) for k, n in ONUS_CAMPOS.items()}
    if not (o["tipo"] or o["credor"] or o["valor"]):
        return None
    o["situacao"] = raw.get("situacao") if raw.get("situacao") in ONUS_SITUACOES else "vigor"
    o["safra"] = bool(raw.get("safra"))
    o["ia"] = bool(raw.get("ia"))
    o["aditivos"] = [_txt(x, 12) for x in (raw.get("aditivos") or [])[:6] if _txt(x, 12)]
    o["valor_num"] = max(0.0, round(to_float(raw.get("valor_num")), 2)) if not re.search(r"(?i)cz|cr\$", o["valor"]) else 0.0
    return o


def _clean_dados(raw: dict) -> dict:
    out = {k: _txt(raw.get(k), n) for k, n in DADOS.items() if _txt(raw.get(k), n)}
    for k in DADOS_SIM_NAO:
        if k in raw:
            out[k] = bool(raw.get(k))
    if isinstance(raw.get("onus"), list):
        out["onus"] = [o for o in (_clean_onus(x) for x in raw["onus"][:40]) if o]
    if isinstance(raw.get("origem"), dict):
        out["origem"] = {k: max(0, min(99, int(to_float(raw["origem"].get(k))))) for k in ("certidao", "sisgeo", "digitados")}
    return out


# --------------------------------------------------------------------------- contas

def compute(data: dict) -> dict:
    """Todas as contas da avaliação, a partir dos dados guardados."""
    amostras = []
    for a in data.get("amostras") or []:
        por_ha = a["preco"] / a["area"] if a["area"] > 0 else 0.0
        amostras.append({**a, "por_ha": round(por_ha, 2)})
    validos = [a["por_ha"] for a in amostras if a["por_ha"] > 0]
    media = sum(validos) / len(validos) if validos else 0.0
    desvio = max((abs(v - media) / media * 100 for v in validos), default=0.0) if media else 0.0
    ideal = to_float(data.get("ideal_ha")) or media
    classes, terra, area_total, nota = [], 0.0, 0.0, 0.0
    for c in data.get("classes") or []:
        fa = ACESSO.get(c["acesso"], 1.0)
        fator = c["fator_classe"] * fa
        valor_ha = ideal * fator
        valor = c["area"] * valor_ha
        terra += valor
        area_total += c["area"]
        nota += c["area"] * fator
        classes.append({**c, "color": GRUPO[c["key"]][2] if c.get("key") in GRUPO else c.get("color") or "#8A958D", "classe_nome": CLASSE[c["classe"]][1], "subclasse": f"{c['classe']}{c['limite']}", "fator_acesso": fa, "fator": round(fator, 4),
                        "valor_ha": round(valor_ha, 2), "valor": round(valor, 2)})
    hoje_ano = date.today().year
    benfs, bsum, nsum = [], 0.0, 0.0
    for b in data.get("benfeitorias") or []:
        f = benf_fator(b["estado"], b["uso"])
        novo = b["qtd"] * b["custo"]
        hoje = novo * f
        bsum += hoje
        nsum += novo
        idade = hoje_ano - b["ano"] if b["ano"] else None
        sub = " · ".join(x for x in [f"{num(b['qtd'], 2 if b['qtd'] % 1 else 0)} {b['unidade']}", str(b["ano"]) if b["ano"] else "", ESTADOS[b["estado"]],
                                    f"uso {int(USOS[b['uso']][1] * 100)}%" if b["uso"] else ""] if x)
        benfs.append({**b, "fator": f, "novo": round(novo, 2), "hoje": round(hoje, 2), "idade": idade, "sub": sub, "tipo_nome": TIPO[b["tipo"]][1]})
    total = terra + bsum
    arred = round(total, 2)  # valor exato, até os centavos (sem arredondar para o milhar)
    return {
        "ideal_ha": round(ideal, 2), "ideal_da_pesquisa": not to_float(data.get("ideal_ha")), "media_ha": round(media, 2), "desvio_pct": round(desvio, 1),
        "amostras": amostras, "classes": classes, "terra": round(terra, 2), "area": round(area_total, 4), "nota": round(nota / area_total, 2) if area_total else 0.0,
        "benfeitorias": benfs, "benf": round(bsum, 2), "benf_novas": round(nsum, 2), "total": round(total, 2), "valor": arred,
        "por_ha": round(arred / area_total, 2) if area_total else 0.0,
        "pct_terra": round(100 * terra / total) if total else 0, "pct_benf": round(100 * bsum / total) if total else 0,
    }


# --------------------------------------------------------------------------- guardar

def _prop(db: Session, scope: Any, property_id: Any) -> AreaProperty:
    prop = get_property(db, scope, property_id)
    if prop is None:
        raise AreaRecordError("Imóvel não encontrado. Atualize a página.")
    return prop


def for_cession(db: Session, scope: Any, prop: AreaProperty) -> list[str]:
    """Benfeitorias marcadas na avaliação para entrar no contrato de cessão, já com a medida."""
    av = current(db, scope, prop)
    out = []
    for b in ((av.data or {}).get("benfeitorias") or []) if av else []:
        if b.get("cessao") and b.get("nome"):
            medida = f" ({num(b.get('qtd'), 2 if b.get('unidade') in ('ha', 'km') else 0)} {b.get('unidade')})" if b.get("qtd") and b.get("unidade") else ""
            out.append(f"{b['nome']}{medida}"[:60])
    return out


def current(db: Session, scope: Any, prop: AreaProperty, *, create: bool = False, by: str = "") -> AreaValuation | None:
    org = _org(scope)
    q = db.query(AreaValuation).filter(AreaValuation.property_id == prop.id)
    q = q.filter(AreaValuation.organization_id.is_(None) if org is None else AreaValuation.organization_id == org)
    # a aberta é a mais nova, salvo quando uma guardada foi reaberta ("aberta_em" na própria avaliação)
    todas = q.order_by(AreaValuation.id.desc()).limit(50).all()
    v = max(todas, key=lambda x: ((x.data or {}).get("aberta_em") or "", x.id)) if todas else None
    if v is None and create:
        v = AreaValuation(organization_id=org, property_id=prop.id, data={"classes": [], "amostras": [], "benfeitorias": [], "dados": {}}, created_by=(by or "")[:255])
        db.add(v)
        db.flush()
    return v


def _photo_ids(db: Session, v: AreaValuation) -> set[int]:
    return {pid for (pid,) in db.query(AreaValuationPhoto.id).filter(AreaValuationPhoto.valuation_id == v.id).all()}


_CADASTRO_DO_LAUDO = {"nome": "name", "municipio": "location", "matricula": "registration", "area": "declared_area_ha"}


def _cadastro_do_laudo(db: Session, scope: Any, prop: AreaProperty, raw: Any) -> None:
    """Campos que a certidão mostrou diferentes e que a pessoa corrigiu no passo 2 do Dados do laudo vão para o cadastro do
    imóvel, com as mesmas regras do cadastro (nome, município, matrícula e área na matrícula)."""
    from app.services.area_records import save_property

    if not isinstance(raw, dict):
        return
    mudou = {campo: str(raw[k]).strip() for k, campo in _CADASTRO_DO_LAUDO.items() if raw.get(k) not in (None, "")}
    if "registration" in mudou and not mudou["registration"].strip(" .,-"):
        raise AreaRecordError("Confira a matrícula.")
    if mudou:
        save_property(db, scope, mudou, prop_id=prop.id)


def save_part(db: Session, scope: Any, property_id: Any, part: str, value: Any, *, by: str = "") -> dict:
    prop = _prop(db, scope, property_id)
    v = current(db, scope, prop, create=True, by=by)
    data = dict(v.data or {})
    if part == "classes":
        rows = [_clean_classe(x) for x in (value or []) if isinstance(x, dict)][:30]
        data["classes"] = rows
    elif part == "ideal_ha":
        data["ideal_ha"] = max(0.0, round(to_float(value), 2))
    elif part == "amostras":
        data["amostras"] = [_clean_amostra(x) for x in (value or []) if isinstance(x, dict)][:40]
    elif part == "benfeitoria":
        if not isinstance(value, dict):
            raise AreaRecordError("Benfeitoria inválida.")
        item = _clean_benf(value, _photo_ids(db, v))
        if item["qtd"] <= 0:
            raise AreaRecordError("Informe a quantidade da benfeitoria.")
        if item["custo"] <= 0:
            raise AreaRecordError("Informe quanto custa uma nova, por unidade.")
        lst = [b for b in (data.get("benfeitorias") or []) if b.get("id") != item["id"]]
        old = next((i for i, b in enumerate(data.get("benfeitorias") or []) if b.get("id") == item["id"]), None)
        if old is None and len(lst) >= MAX_ITENS:
            raise AreaRecordError("Esta avaliação já tem benfeitorias demais.")
        lst.insert(old if old is not None else len(lst), item)
        data["benfeitorias"] = lst
    elif part == "excluir_benfeitoria":
        data["benfeitorias"] = [b for b in (data.get("benfeitorias") or []) if b.get("id") != str(value)]
    elif part == "dados":
        raw = value if isinstance(value, dict) else {}
        data["dados"] = _clean_dados(raw)
        if raw.get("salvar_roteiro") and data["dados"].get("roteiro"):
            prop.access_route = data["dados"]["roteiro"]
        _cadastro_do_laudo(db, scope, prop, raw.get("cadastro"))
    else:
        raise AreaRecordError("Parte desconhecida da avaliação.")
    v.data = data
    v.updated_at = datetime.now().replace(microsecond=0)
    db.commit()
    return state(db, scope, prop.id)


def _analysis(db: Session, scope: Any, prop: AreaProperty) -> tuple[dict, list[dict]]:
    from app.services import sisgeo_saved

    if not prop.geometry:
        raise AreaRecordError("O imóvel ainda não tem perímetro. Informe o perímetro e faça a análise.")
    saved = sisgeo_saved.load(db, scope, prop.geometry)
    uso = (saved.get("partes") or {}).get("uso")
    if not uso or not uso.get("classes"):
        raise AreaRecordError("Não há análise de uso do solo guardada para este imóvel. Faça a análise no SiSGeo e tente de novo.")
    classes = [{"key": _txt(c.get("key"), 40), "name": _txt(c.get("name"), 80) or "Uso do solo", "color": _txt(c.get("color"), 9) or "#8A958D",
                "area": round(to_float(c.get("hectares")), 4)} for c in uso["classes"] if c.get("key") and to_float(c.get("hectares")) > 0]
    return {"data": saved.get("data") or "", "source": _txt(uso.get("source"), 80)}, classes


def _clean_map(raw: Any, classes: list[dict]) -> dict:
    raw = raw if isinstance(raw, dict) else {}
    ok = {g[0] for g in GRUPOS if g[0] != "app"} | {FORA}
    return {c["key"]: raw[c["key"]] if raw.get(c["key"]) in ok else GRUPO_DO_USO.get(c["key"], "sede") for c in classes}


def group_areas(classes: list[dict], mapa: dict, app_ha: float) -> list[dict]:
    """Soma os usos da análise nos grupos da terra nua. A APP vem do recibo do CAR e sai de dentro da reserva e mata."""
    out = {g[0]: {"area": 0.0, "partes": []} for g in GRUPOS}
    for c in classes:
        g = mapa.get(c["key"], "sede")
        if g == FORA or g not in out:
            continue
        out[g]["area"] += c["area"]
        out[g]["partes"].append({"name": c["name"], "area": c["area"]})
    app = min(max(0.0, app_ha or 0.0), out["reserva"]["area"])
    if app > 0:
        out["reserva"]["area"] -= app
        out["app"] = {"area": app, "partes": [{"name": "APP do recibo do CAR", "area": app}]}
    return [{"key": k, "name": GRUPO[k][1], "color": GRUPO[k][2], "area": round(v["area"], 4), "partes": v["partes"]} for k, v in out.items() if v["area"] > 0]


def land_use_preview(db: Session, scope: Any, property_id: Any) -> dict:
    """O que a janela "Trazer o uso do solo" mostra: a análise guardada, como cada uso entra e a APP do CAR."""
    prop = _prop(db, scope, property_id)
    info, classes = _analysis(db, scope, prop)
    v = current(db, scope, prop)
    data = (v.data if v else None) or {}
    return {"analises": [{"data": info["data"], "area": round(sum(c["area"] for c in classes), 4), "classes": classes}],
            "mapa": _clean_map(data.get("uso_mapa"), classes), "app_ha": round(to_float(prop.app_ha), 4),
            "grupos": [{"key": g[0], "name": g[1], "color": g[2]} for g in GRUPOS]}


def import_land_use(db: Session, scope: Any, property_id: Any, mapping: Any = None, *, by: str = "") -> dict:
    """Traz as áreas de uso do solo da análise guardada, somadas nos grupos da terra nua (o técnico confere as classes depois)."""
    prop = _prop(db, scope, property_id)
    info, classes = _analysis(db, scope, prop)
    v = current(db, scope, prop, create=True, by=by)
    data = dict(v.data or {})
    mapa = _clean_map(mapping if mapping is not None else data.get("uso_mapa"), classes)
    old = {c.get("key"): c for c in data.get("classes") or []}
    rows = []
    for g in group_areas(classes, mapa, to_float(prop.app_ha)):
        before = old.get(g["key"], {})
        rows.append(_clean_classe({**g, "classe": before.get("classe") or GRUPO[g["key"]][3], "limite": before.get("limite", ""),
                                   "fator_classe": before.get("fator_classe"), "acesso": before.get("acesso", "Ótima"), "origem": "analise", "area_analise": g["area"]}))
    rows += [_clean_classe(c) for k, c in old.items() if k not in GRUPO]  # usos informados à mão ficam
    data["classes"] = rows
    data["uso_mapa"] = mapa
    data["uso_data"] = info["data"]
    data["uso_fonte"] = info["source"]
    v.data = data
    v.updated_at = datetime.now().replace(microsecond=0)
    db.commit()
    return state(db, scope, prop.id)


def _copy_photos(db: Session, src: AreaValuation, dst: AreaValuation) -> dict[int, int]:
    ids = {}
    for r in db.query(AreaValuationPhoto).options(undefer(AreaValuationPhoto.image)).filter(AreaValuationPhoto.valuation_id == src.id).all():
        n = AreaValuationPhoto(organization_id=r.organization_id, valuation_id=dst.id, content_type=r.content_type, image=r.image)
        db.add(n)
        db.flush()
        ids[r.id] = n.id
    return ids


def _of_property(db: Session, scope: Any, prop: AreaProperty):
    org = _org(scope)
    q = db.query(AreaValuation).filter(AreaValuation.property_id == prop.id)
    return q.filter(AreaValuation.organization_id.is_(None) if org is None else AreaValuation.organization_id == org)


def new_from(db: Session, scope: Any, property_id: Any, source_id: Any = None, *, by: str = "") -> dict:
    """Nova avaliação a partir de uma já feita (a atual ou uma anterior): copia tudo, fotos inclusive. A de origem fica guardada como estava."""
    import copy

    prop = _prop(db, scope, property_id)
    q = _of_property(db, scope, prop)
    src = q.filter(AreaValuation.id == int(source_id)).first() if str(source_id or "").isdigit() else current(db, scope, prop)
    if src is None:
        raise AreaRecordError("Avaliação não encontrada. Atualize a página.")
    data = copy.deepcopy(src.data or {})
    v = AreaValuation(organization_id=_org(scope), property_id=prop.id, data={}, created_by=(by or "")[:255], updated_at=datetime.now().replace(microsecond=0))
    db.add(v)
    db.flush()
    ids = _copy_photos(db, src, v)
    for b in data.get("benfeitorias") or []:
        b["fotos"] = [ids[f] for f in b.get("fotos") or [] if f in ids]
    data["aberta_em"] = _agora()
    v.data = data
    db.commit()
    return state(db, scope, prop.id)


def _agora() -> str:
    return datetime.now().isoformat(timespec="microseconds")


def reopen(db: Session, scope: Any, property_id: Any, valuation_id: Any) -> dict:
    """Volta para uma avaliação guardada sem copiar nada; a que estava aberta fica guardada como estava."""
    prop = _prop(db, scope, property_id)
    v = _of_property(db, scope, prop).filter(AreaValuation.id == int(valuation_id)).first() if str(valuation_id or "").isdigit() else None
    if v is None:
        raise AreaRecordError("Avaliação não encontrada. Atualize a página.")
    v.data = {**(v.data or {}), "aberta_em": _agora()}  # não mexe em updated_at: reabrir não muda a avaliação
    db.commit()
    return state(db, scope, prop.id)


def delete_current(db: Session, scope: Any, property_id: Any) -> dict:
    """Exclui a avaliação aberta (rascunho ou não). Os laudos já emitidos ficam guardados; a anterior, se houver, volta a ser a aberta."""
    prop = _prop(db, scope, property_id)
    v = current(db, scope, prop)
    if v is None:
        raise AreaRecordError("Não há avaliação para excluir.")
    db.query(AreaValuationReport).filter(AreaValuationReport.valuation_id == v.id).update({AreaValuationReport.valuation_id: None}, synchronize_session=False)
    db.query(AreaValuationPhoto).filter(AreaValuationPhoto.valuation_id == v.id).delete(synchronize_session=False)
    db.delete(v)
    db.commit()
    return state(db, scope, prop.id)


def _history(db: Session, scope: Any, prop: AreaProperty, reps: list[AreaValuationReport]) -> list[dict]:
    out = []
    aberta = getattr(current(db, scope, prop), "id", None)
    for v in _of_property(db, scope, prop).order_by(AreaValuation.id.desc()).limit(20):
        c = compute(v.data or {})
        when = v.updated_at or v.created_at
        mine = [r for r in reps if r.valuation_id == v.id]
        out.append({"id": v.id, "aberta": v.id == aberta, "date": when.strftime("%d/%m/%Y") if when else "", "valor": c["valor"], "area": c["area"], "benf": len(c["benfeitorias"]),
                    "laudos": [{"id": r.id, "number": r.number, "date": r.created_at.strftime("%d/%m/%Y") if r.created_at else ""} for r in mine]})
    return out


def add_photo(db: Session, scope: Any, property_id: Any, image: bytes, content_type: str, *, by: str = "") -> int:
    from PIL import Image
    import io

    prop = _prop(db, scope, property_id)
    if not image:
        raise AreaRecordError("Escolha uma foto.")
    if len(image) > MAX_FOTO_BYTES:
        raise AreaRecordError("A foto passa de 6 MB. Envie uma menor.")
    try:
        img = Image.open(io.BytesIO(image))
        img.thumbnail((1600, 1600))
        out = io.BytesIO()
        img.convert("RGB").save(out, "JPEG", quality=84)
    except Exception as exc:
        raise AreaRecordError("Não consegui abrir essa foto. Envie em JPG ou PNG.") from exc
    v = current(db, scope, prop, create=True, by=by)
    row = AreaValuationPhoto(organization_id=_org(scope), valuation_id=v.id, content_type="image/jpeg", image=out.getvalue())
    db.add(row)
    db.commit()
    return row.id


def photo(db: Session, scope: Any, photo_id: Any) -> bytes | None:
    try:
        pid = int(photo_id)
    except (TypeError, ValueError):
        return None
    row = db.query(AreaValuationPhoto).options(undefer(AreaValuationPhoto.image)).filter(AreaValuationPhoto.id == pid).first()
    if row is None:
        return None
    v = db.get(AreaValuation, row.valuation_id)
    if v is None or get_property(db, scope, v.property_id) is None:
        return None
    return row.image


# --------------------------------------------------------------------------- o que a tela recebe

def _grau(n: int) -> str:
    """Grau de fundamentação estimado pela quantidade de negócios da pesquisa (tratamento por fatores)."""
    return "III" if n >= 12 else "II" if n >= 5 else "I" if n >= 3 else ""


def _checklist(data: dict, calc: dict, docs: list[dict], n_owners: int, n_mats: int) -> list[dict]:
    dados = data.get("dados") or {}
    n_am = len(calc["amostras"])
    benfs = calc["benfeitorias"]
    sem_foto = sum(1 for b in benfs if not b.get("fotos"))
    inteiro = any(d["kind"].startswith("matricula:") and d["status"] in ("ok", "velho") for d in docs)
    falta = [t for t, ok in (("confrontações", bool(dados.get("confrontacoes"))), ("a certidão de inteiro teor", inteiro),
                             ("a data da vistoria", bool(dados.get("data_vistoria")))) if not ok]
    uso_sub = (f"Da análise do SiSGeo de {data['uso_data']}" if data.get("uso_data") and any(c.get("origem") == "analise" for c in calc["classes"])
               else "Informadas à mão") if calc["classes"] else "Traga da análise ou informe à mão"
    valor_sub = (f"{n_am} {'negócio parecido' if n_am == 1 else 'negócios parecidos'} na região" if calc["ideal_da_pesquisa"] else "Hectare ideal informado à mão") \
        if calc["ideal_ha"] else "Falta o valor do hectare na região"
    return [
        {"key": "uso", "label": "Áreas do uso do solo", "ok": bool(calc["classes"]), "sub": uso_sub, "acao": "" if calc["classes"] else "Informar"},
        {"key": "valor", "label": "Valor da terra", "ok": calc["ideal_ha"] > 0, "sub": valor_sub, "acao": "" if calc["ideal_ha"] else "Informar"},
        {"key": "benf", "label": "Benfeitorias", "ok": bool(benfs), "sub": f"{len(benfs)} {'cadastrada' if len(benfs) == 1 else 'cadastradas'}" if benfs
         else "Nenhuma ainda · o laudo pode sair sem", "acao": "" if benfs else "Adicionar"},
        {"key": "prop", "label": "Proprietários e matrículas", "ok": n_owners > 0 and n_mats > 0,
         "sub": f"{n_owners} {'proprietário' if n_owners == 1 else 'proprietários'} · {n_mats} {'matrícula' if n_mats == 1 else 'matrículas'}",
         "acao": "" if n_owners > 0 and n_mats > 0 else "Completar"},
        {"key": "dados", "label": "Dados do laudo", "ok": not falta, "sub": "Confrontações, vistoria e certidão conferidas" if not falta
         else "Falta" + ("m " if len(falta) > 1 else " ") + (", ".join(falta[:-1]) + " e " + falta[-1] if len(falta) > 1 else falta[0]), "acao": "Completar" if falta else ""},
        {"key": "fotos", "label": "Fotos das benfeitorias", "ok": not sem_foto, "sub": ("Todas com foto" if benfs else "Sem benfeitorias") if not sem_foto
         else f"Falta{'m' if sem_foto > 1 else ''} {sem_foto} · o laudo sai sem elas", "acao": "Enviar fotos" if sem_foto else ""},
    ]


def _quando(d: datetime | None) -> str:
    return d.strftime("%d/%m/%Y às %H:%M") if d else ""


def _laudo_atual(v: AreaValuation, r: AreaValuationReport) -> dict:
    """O último laudo desta avaliação e se ela mudou depois dele (a hora da emissão fica guardada na própria avaliação)."""
    try:
        em = datetime.fromisoformat((v.data or {}).get("laudo_em") or "")
    except ValueError:
        em = None
    if em is not None and (v.data or {}).get("laudo_id") != r.id:
        em = None
    mudou = bool(em and v.updated_at and v.updated_at > em)
    return {"id": r.id, "number": r.number, "value": brl(r.value), "date": _quando(em) or (r.created_at.strftime("%d/%m/%Y") if r.created_at else ""),
            "mudou": mudou, "alterada": _quando(v.updated_at) if mudou else ""}


def state(db: Session, scope: Any, property_id: Any) -> dict:
    from app.services import area_property_docs, sisgeo_saved
    from app.services.area_cessions import owners

    prop = _prop(db, scope, property_id)
    v = current(db, scope, prop)
    data = (v.data if v else None) or {"classes": [], "amostras": [], "benfeitorias": [], "dados": {}}
    calc = compute(data)
    analise = sisgeo_saved.dates(db, scope).get(prop.id) if prop.geometry else None
    org = _org(scope)
    reps = db.query(AreaValuationReport).filter(AreaValuationReport.property_id == prop.id)
    reps = reps.filter(AreaValuationReport.organization_id.is_(None) if org is None else AreaValuationReport.organization_id == org)
    reps = reps.order_by(AreaValuationReport.id.desc()).limit(40).all()
    docs = area_property_docs.list_docs(db, scope, prop.id)
    n_owners = len(owners(db, scope, prop))
    n_mats = len(area_property_docs.matriculas(prop))
    emitidos = [r for r in reps if v and r.valuation_id == v.id]
    return {
        "property": {"id": prop.id, "name": prop.name, "location": prop.location or "", "area_label": fmt_ha(prop.declared_area_ha or prop.area_ha, 4),
                     "area_ha": prop.declared_area_ha or prop.area_ha, "has_geometry": bool(prop.geometry), "car_number": prop.car_number or "",
                     "registration": prop.registration or "", "owners": n_owners, "matriculas": n_mats, "app_ha": round(to_float(prop.app_ha), 4)},
        "valuation": {"id": v.id if v else None, "updated": (v.updated_at or v.created_at).strftime("%d/%m/%Y") if v and (v.updated_at or v.created_at) else "",
                      "uso_data": data.get("uso_data", ""), "uso_fonte": data.get("uso_fonte", ""), "dados": data.get("dados") or {}, "ideal_ha_set": to_float(data.get("ideal_ha")),
                      "emissao": data.get("emissao") or {},
                      "laudo": _laudo_atual(v, emitidos[0]) if emitidos else None},
        "calc": calc,
        "grau": _grau(len(calc["amostras"])),
        "modelo": _modelo(db, scope),
        "checklist": _checklist(data, calc, docs["items"], n_owners, n_mats),
        "history": _history(db, scope, prop, reps),
        "analysis": analise,
        "docs": docs["items"],
        "reports": [{"id": r.id, "number": r.number, "value": brl(r.value), "date": r.created_at.strftime("%d/%m/%Y") if r.created_at else "", "purpose": r.purpose}
                    for r in reps[:20]],
        "options": {"tipos": [{"key": t[0], "label": t[1], "unit": t[2], "units": t[3]} for t in TIPOS], "catalogo": catalog_items(db), "estados": ESTADOS,
                    "usos": [{"label": n, "pct": int(f * 100)} for n, f in USOS], "fator": FATOR,
                    "classes": [{"key": c[0], "name": c[1], "fator": c[2]} for c in CLASSES], "limites": [[k, t] for k, t in LIMITES.items()],
                    "acessos": [{"label": n, "fator": f} for n, f in ACESSOS], "grupos": [{"key": g[0], "name": g[1], "color": g[2]} for g in GRUPOS]},
    }


# --------------------------------------------------------------------------- emitir o laudo

def _modelo(db: Session, scope: Any) -> dict:
    """Partes do modelo de avaliação (aba Laudos): já vêm marcadas ou não na janela de emitir."""
    from app.services import area_report_settings

    return area_report_settings.model(db, scope, "avaliacao")["partes"]


def map_overlays(overlays: list[dict], grupos: dict) -> list[dict]:
    """Pinta cada camada do mapa com a cor do grupo da avaliação, a mesma da legenda (a análise usa as cores dela).

    O uso que ficou fora da avaliação some do mapa."""
    import base64
    import io

    from PIL import Image

    out = []
    for item in overlays or []:
        key = str(item.get("key") or "")
        grupo = grupos.get(key) or GRUPO_DO_USO.get(key, "sede")
        text = str(item.get("image") or "")
        if grupo == FORA or grupo not in GRUPO or not text.startswith("data:image/png;base64,"):
            continue
        try:
            img = Image.open(io.BytesIO(base64.b64decode(text.split(",", 1)[1]))).convert("RGBA")
        except Exception:
            continue
        color = GRUPO[grupo][2].lstrip("#")
        solid = Image.new("RGBA", img.size, (int(color[0:2], 16), int(color[2:4], 16), int(color[4:6], 16), 255))
        solid.putalpha(img.getchannel("A"))
        buf = io.BytesIO()
        solid.save(buf, "PNG", optimize=True)
        out.append({**item, "image": "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()})
    return out


def report_data(db: Session, scope: Any, prop: AreaProperty, v: AreaValuation, *, number: str, purpose: str, technician: int, attach: list[str],
                photos: bool, extra: dict | None = None, mapa: bool = True) -> dict:
    from app.services import area_company, area_property_docs, sisgeo_saved
    from app.services.area_cessions import owners
    from app.services.area_records import fmt_document

    data = v.data or {}
    calc = compute(data)
    if not calc["classes"]:
        raise AreaRecordError("Informe as áreas de uso do solo antes de emitir o laudo.")
    if calc["ideal_ha"] <= 0:
        raise AreaRecordError("Informe o valor do hectare ideal na região ou adicione negócios na pesquisa de mercado.")
    docs = area_company.for_documents(db, scope)
    company = area_company.get(db, scope)
    techs = docs.get("technicians") or []
    tech = techs[technician] if 0 <= technician < len(techs) else (techs[0] if techs else {})
    own = owners(db, scope, prop)
    pdfs = area_property_docs.current_pdfs(db, scope, prop.id, attach)
    labels = {i["kind"]: i for i in area_property_docs.list_docs(db, scope, prop.id)["items"]}
    pics = []
    if photos:
        names = {f: b["nome"] for b in data.get("benfeitorias") or [] for f in b.get("fotos") or []}
        rows = db.query(AreaValuationPhoto).options(undefer(AreaValuationPhoto.image)).filter(AreaValuationPhoto.valuation_id == v.id).all()
        pics = [(names[r.id], r.image) for r in rows if r.id in names and r.image]
    uso_mapa = None
    if mapa and data.get("uso_fonte") and prop.geometry:
        uso_mapa = (sisgeo_saved.load(db, scope, prop.geometry).get("partes") or {}).get("uso")
    parcels = [x for x in (prop.parcels or []) if x.get("registration")]
    return {
        "number": number, "issued": date.today(), "purpose": purpose, "calc": calc, "dados": data.get("dados") or {}, "emissao": extra or {},
        "uso_data": data.get("uso_data", ""), "uso_fonte": data.get("uso_fonte", ""), "uso_mapa": uso_mapa, "uso_grupos": data.get("uso_mapa") or {}, "geometry": prop.geometry,
        "property": {"name": prop.name, "location": prop.location or "", "area_label": fmt_ha(prop.declared_area_ha or prop.area_ha, 4),
                     "owners": ", ".join(f"{o['name']}{' (' + o['share_label'] + ')' if len(own) > 1 else ''}" for o in own),
                     "ccir": fmt_ccir(prop.ccir_number), "itr": prop.itr_number or "", "registration": prop.registration or "", "office": prop.registry_office or "",
                     "car": prop.car_number or "", "parcels": parcels, "access": prop.access_route or "",
                     "rl": fmt_ha(prop.legal_reserve_ha) if prop.legal_reserve_ha else "", "app": fmt_ha(prop.app_ha) if prop.app_ha else ""},
        "company": {"name": docs.get("company") or "", "document": f"CNPJ {fmt_document(company.document)}" if company and getattr(company, "document", None) else "",
                    "city": " - ".join(x for x in (getattr(company, "city", "") or "", getattr(company, "state", "") or "") if x) if company else ""},
        "logo": company.logo if company and getattr(company, "has_logo", False) else None,
        "technician": {"name": tech.get("name", ""), "title": tech.get("role", ""), "council": area_company.registry_label(tech.get("registry", ""))},
        "photos": pics,
        "attachments": [(k, b) for k, _, b in pdfs],
        "doc_list": [(labels.get(k, {}).get("label", k), labels.get(k, {}).get("pages", 0)) for k, _, _ in pdfs],
        "versions": [(k, ver) for k, ver, _ in pdfs],
    }


EMISSAO = {"banco": 120, "solicitante": 120, "art": 40}


def emit(db: Session, scope: Any, property_id: Any, *, purpose: str, technician: int = 0, attach: list[str] | None = None, photos: bool = True,
         by: str = "", extra: dict | None = None, mapa: bool = True) -> AreaValuationReport:
    from app.services import area_property_docs, area_valuation_pdf

    prop = _prop(db, scope, property_id)
    v = current(db, scope, prop)
    if v is None:
        raise AreaRecordError("Comece a avaliação antes de emitir o laudo.")
    org = _org(scope)
    kinds = [area_property_docs.check_kind(k) for k in (attach or [])][:20]
    from app.services import area_report_settings as ars

    number = ars.take_number(db, scope, "avaliacao", "", by)
    modelo = ars.model(db, scope, "avaliacao")
    extra = {k: _txt((extra or {}).get(k), n) for k, n in EMISSAO.items() if _txt((extra or {}).get(k), n)}
    data = report_data(db, scope, prop, v, number=number, purpose=_txt(purpose, 120), technician=technician, attach=kinds, photos=photos, extra=extra, mapa=mapa)
    p = data["property"]
    data.update(partes=modelo["partes"], contact=ars.footer_line(db, scope), texto_final=ars.fill(modelo["texto"], {
        "imóvel": p["name"], "município": p["location"], "proprietários": p["owners"], "valor total": f"R$ {brl(data['calc']['valor'])}",
        "técnico": data["technician"]["name"], "data": date.today().strftime("%d/%m/%Y")}))
    pdf = area_valuation_pdf.build(data)
    slug = re.sub(r"[^a-z0-9]+", "_", (prop.name or "imovel").lower()).strip("_")[:40]
    row = AreaValuationReport(organization_id=org, valuation_id=v.id, property_id=prop.id, number=number, value=data["calc"]["valor"], purpose=_txt(purpose, 120),
                              attachments=[{"kind": k, "version": ver} for k, ver in data["versions"]],
                              file_name=f"laudo_avaliacao_{re.sub(r'[^A-Za-z0-9]+', '_', number)}_{slug}.pdf", pdf=pdf, created_by=(by or "")[:255])
    db.add(row)
    db.flush()
    v.data = {**(v.data or {}), "emissao": {**extra, "finalidade": _txt(purpose, 120)}, "laudo_id": row.id,
              "laudo_em": datetime.now().replace(microsecond=0).isoformat()}
    for k, ver in data["versions"]:
        area_property_docs.mark_used(db, org, prop.id, k, ver, laudo=number, by=by)
    db.commit()
    return row


def report_pdf(db: Session, scope: Any, report_id: Any) -> tuple[bytes, str] | None:
    try:
        rid = int(report_id)
    except (TypeError, ValueError):
        return None
    org = _org(scope)
    q = db.query(AreaValuationReport).options(undefer(AreaValuationReport.pdf)).filter(AreaValuationReport.id == rid)
    row = q.filter(AreaValuationReport.organization_id.is_(None) if org is None else AreaValuationReport.organization_id == org).first()
    if row is None or not row.pdf or not row.property_id or get_property(db, scope, row.property_id) is None:
        return None
    return row.pdf, row.file_name
