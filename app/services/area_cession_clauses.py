"""Cláusulas do contrato de cessão: o modelo do SiSGeo, as que cada contrato muda e as "Minhas cláusulas" da empresa.

As cláusulas guardam o texto com marcas de dados do cadastro, como ``[[cessionario]]`` ou ``[[safras]]``; o PDF troca cada marca
pelo valor de agora. Uma cláusula do modelo que ninguém mudou fica só com a chave (``{"key": "objeto"}``) e continua acompanhando
o cadastro, inclusive o plural de "os proprietários". A numeração (Cláusula primeira, Parágrafo único...) sai da ordem da lista.
"""

from __future__ import annotations

import re
import secrets
from datetime import date
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_cession import AreaCession, AreaContractClause
from app.services.area_records import AreaRecordError, _clean, _org, _org_filter

MAX_CLAUSES = 30
MAX_PARAS = 20
MAX_TEXT = 3000
MARK = re.compile(r"\[\[([a-z_]+)\]\]")
MODEL_TITLES = {"objeto": "Objeto", "preco": "Preço e pagamento", "partilha": "Partilha da produção", "resp": "Responsabilidades", "vig": "Vigência"}
ORDINAL = ["primeira", "segunda", "terceira", "quarta", "quinta", "sexta", "sétima", "oitava", "nona", "décima"]
PARAGRAPH = ["primeiro", "segundo", "terceiro", "quarto", "quinto", "sexto", "sétimo", "oitavo", "nono", "décimo"]
MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"]


def ordinal(i: int) -> str:
    """0 → primeira, 10 → décima primeira, 20 → vigésima..."""
    if i < 10:
        return ORDINAL[i]
    tens, unit = divmod(i + 1, 10)
    head = {1: "décima", 2: "vigésima", 3: "trigésima"}.get(tens, "trigésima")
    return head + (f" {ORDINAL[unit - 1]}" if unit else "")


def paragraph_label(j: int, total: int) -> str:
    """Rótulo do parágrafo j (o 0 é o texto principal, sem rótulo)."""
    if j == 0:
        return ""
    if total == 2:
        return "Parágrafo único."
    return f"Parágrafo {PARAGRAPH[j - 1] if j - 1 < len(PARAGRAPH) else str(j) + 'º'}."


def _join(items: list[str]) -> str:
    items = [x for x in items if x]
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " e " + items[-1] if items else ""


def _long_date(d: date | None) -> str:
    return f"{d.day} de {MONTHS[d.month - 1]} de {d.year}" if d else ""


# --------------------------------------------------------------------------- dados do cadastro


def model_keys(kind: str) -> list[str]:
    return ["objeto"] + (["preco"] if kind == "arrendamento" else []) + (["partilha"] if kind == "parceria" else []) + ["resp", "vig"]


def values(data: dict) -> dict[str, str]:
    """O valor de cada marca neste contrato."""
    from app.services.area_cession_pdf import ha_label, place_label

    labels = data["labels"]
    many = len(data.get("grantors") or []) > 1
    hv = data.get("harvests") or []
    price = data.get("price") or {}
    prop = data.get("property") or {}
    low = lambda s: (s[:1].lower() + s[1:]) if s else ""  # noqa: E731
    return {
        "proprietarios": (labels[1] if many else labels[3]).upper(),
        "cessionario": labels[2].upper(),
        "safras": f"das safras {_join(hv)} e da imediatamente seguinte" if hv else "das safras do período do contrato",
        "imovel": prop.get("name") or "",
        "area": ha_label(data.get("area_ha")),
        "municipio": place_label(prop.get("location") or "") or (prop.get("location") or ""),
        "inicio": data["start"].strftime("%d/%m/%Y") if data.get("start") else "",
        "termino": data["end"].strftime("%d/%m/%Y") if data.get("end") else "",
        "preco": price.get("value") or "o valor ajustado",
        "pagamento": low(price.get("payment") or ""),
        "vencimento": price.get("due") or "",
        "local_pagamento": price.get("place") or "",
        "reajuste": low(price.get("readjust") or ""),
        "partilha": (price.get("share") or "").rstrip("%").strip() + "%",
        "entrega": price.get("delivery") or "",
    }


def tokens(kind: str, labels: tuple | list) -> list[dict]:
    """Os botões "Pôr um dado do cadastro" do editor."""
    out = [("proprietarios", "Proprietários"), ("cessionario", labels[2]), ("imovel", "Nome do imóvel"), ("area", "Área cedida"),
           ("safras", "Safras"), ("municipio", "Município"), ("inicio", "Data de início"), ("termino", "Data de término")]
    if kind == "arrendamento":
        out += [("preco", "Preço"), ("vencimento", "Vencimento"), ("reajuste", "Reajuste")]
    if kind == "parceria":
        out += [("partilha", "Partilha"), ("entrega", "Entrega")]
    return [{"key": k, "label": v} for k, v in out]


def fill(text: str, vals: dict[str, str]) -> str:
    return re.sub(r"\s{2,}", " ", MARK.sub(lambda m: vals.get(m.group(1), ""), text)).strip()


# --------------------------------------------------------------------------- o modelo do SiSGeo


def builtin(data: dict) -> list[dict]:
    """As cláusulas do modelo do SiSGeo para este contrato, com as marcas no lugar dos dados: [{key, title, paras}]."""
    kind, labels = data["kind"], data["labels"]
    many = len(data.get("grantors") or []) > 1
    G, L = "[[proprietarios]]", "[[cessionario]]"
    art, cede, dos, aos = ("Os", "cedem", "dos", "aos") if many else ("O", "cede", "do", "ao")
    obj = {
        "comodato": f"{art} {G} {cede} ao {L}, de forma gratuita, o imóvel descrito no item 3, para a exploração indicada no item 4.",
        "arrendamento": f"{art} {G} {cede} ao {L} o uso e gozo do imóvel descrito no item 3, para a exploração indicada no item 4, mediante o preço ajustado neste contrato.",
        "parceria": f"{art} {G} {cede} ao {L} o uso do imóvel descrito no item 3, para a exploração indicada no item 4, com a partilha da produção ajustada neste contrato.",
    }[kind]
    out = [{"key": "objeto", "title": "Objeto", "paras": [
        obj,
        f"O {L} usará somente a área informada no item 4.",
        f"O {L} tem o consentimento irrestrito e irrevogável {dos} {G} para explorar o imóvel, financiar construções, ampliações, reformas, máquinas, "
        "equipamentos fixos e demais benfeitorias que passem a integrar o imóvel, obter crédito rural e indicar o imóvel como área vinculada à aplicação dos recursos.",
        f"Durante toda a vigência, o {L} pode oferecer em garantia de financiamentos a ele concedidos por instituições financeiras a totalidade da produção [[safras]], "
        "obtida com o empreendimento financiado no imóvel, além dos materiais agrários, benfeitorias e semoventes de sua propriedade ali localizados.",
        "O penhor dos produtos dados em garantia em cada safra vale pelo prazo da obrigação garantida, nos termos do artigo 1.439 do Código Civil.",
        "As partes reconhecem o direito da instituição financeira de fiscalizar os empreendimentos financiados e vistoriar os bens vinculados, "
        "que permanecem no imóvel até a liquidação das dívidas, mesmo se o imóvel for vendido.",
    ]}]
    price = data.get("price") or {}
    if kind == "arrendamento":
        pay = [f"O {L} pagará {aos} {G} [[preco]]" + (", [[pagamento]]" if price.get("payment") else "") + "."]
        if price.get("due"):
            pay.append("O pagamento vence [[vencimento]]" + (", em [[local_pagamento]]" if price.get("place") else "") + ".")
        elif price.get("place"):
            pay.append("O pagamento será feito em [[local_pagamento]].")
        if price.get("readjust"):
            pay.append("O valor será reajustado [[reajuste]].")
        out.append({"key": "preco", "title": "Preço e pagamento", "paras": pay})
    elif kind == "parceria":
        part = [f"Da produção obtida no imóvel, [[partilha]] cabem {aos} {G} e o restante ao {L}, conforme o artigo 96 da Lei nº 4.504/1964 (Estatuto da Terra)."]
        if price.get("delivery"):
            part.append(f"A parte {dos} {G} será entregue [[entrega]].")
        out.append({"key": "partilha", "title": "Partilha da produção", "paras": part})
    resp = [f"O {L} cuidará da área destinada à exploração rural e a preservará como se fosse sua.",
            "Fica assegurada a conservação dos recursos naturais, conforme o artigo 13, incisos II, III, IV, V e VI, do Decreto nº 59.566/1966.",
            "Fica assegurada a proteção social e econômica de quem explora a terra, conforme o artigo 13, inciso VII, do Decreto nº 59.566/1966."]
    if kind == "arrendamento":
        resp.append(f"O {L} pagará o preço nas datas combinadas e não poderá ceder ou subarrendar o imóvel sem o consentimento expresso {dos} {G}.")
    out.append({"key": "resp", "title": f"Responsabilidades do {labels[2].lower()}", "paras": resp})
    out.append({"key": "vig", "title": "Vigência", "paras": [
        "O contrato vale pelo prazo informado no item 4.",
        "A renovação da vigência deve ser ajustada por escrito entre as partes.",
        "O contrato termina no fim da vigência ou na forma da lei em vigor.",
        "Ao terminar o contrato, os bens existentes no imóvel devem ser devolvidos de imediato, nas condições em que foram entregues.",
        "O contrato é irrevogável e irretratável para as partes e, no caso de falecimento de qualquer uma delas, obriga os herdeiros e sucessores "
        "ao cumprimento total das cláusulas aqui ajustadas.",
    ]})
    return out


def expand(base: list[dict], saved: list | None) -> list[dict]:
    """Aplica uma lista guardada sobre a base: [{key, title, paras, edited, mine}]. Sem lista guardada, é a própria base."""
    by_key = {m["key"]: m for m in base}
    if not saved:
        return [{"key": m["key"], "title": m["title"], "paras": list(m["paras"]), "edited": False, "mine": False} for m in base]
    out = []
    for item in saved:
        key = item.get("key") or ""
        if item.get("paras"):
            title = item.get("title") or (by_key[key]["title"] if key in by_key else MODEL_TITLES.get(key, "Cláusula"))
            paras = list(item["paras"])
            edited = key in by_key and (paras != by_key[key]["paras"] or title != by_key[key]["title"])
            out.append({"key": key, "title": title, "paras": paras, "edited": edited, "mine": bool(item.get("mine")) and key not in by_key})
        elif key in by_key:
            m = by_key[key]
            out.append({"key": key, "title": m["title"], "paras": list(m["paras"]), "edited": False, "mine": False})
        # cláusula de outro tipo de contrato ou que saiu do contrato padrão: fica de fora
    return out


def model(data: dict) -> list[dict]:
    """A base deste contrato: o contrato padrão da empresa (``data["template"]``) sobre o modelo do SiSGeo."""
    base = builtin(data)
    if not data.get("template"):
        return base
    return [{"key": c["key"], "title": c["title"], "paras": c["paras"]} for c in expand(base, data["template"])]


def current(data: dict) -> list[dict]:
    """As cláusulas deste contrato, na ordem, com as marcas: [{key, title, paras, edited, mine}]. Sem lista guardada, é a base."""
    return expand(model(data), data.get("clauses"))


def freeze(data: dict) -> list[dict]:
    """O texto completo de cada cláusula, para o contrato não mudar mais se o contrato padrão mudar."""
    return [{"key": c["key"], "title": c["title"], "paras": c["paras"], **({"mine": True} if c["mine"] else {})} for c in current(data)]


def resolve(data: dict) -> list[tuple[str, list[str]]]:
    """O texto final de cada cláusula, para o PDF."""
    vals = values(data)
    out = []
    for c in current(data):
        paras = [p for p in (fill(t, vals) for t in c["paras"]) if p]
        if paras:
            out.append((c["title"], paras))
    return out


# --------------------------------------------------------------------------- guardar


def _clean_paras(paras: Any) -> list[str]:
    out = []
    for p in paras if isinstance(paras, list) else []:
        text = re.sub(r"[ \t\r\f\v]+", " ", str(p or "")).replace("\n", " ").strip()[:MAX_TEXT]
        if text:
            out.append(text)
    return out[:MAX_PARAS]


def clean(data: dict, items: Any) -> list[dict] | None:
    """Confere a lista que veio do editor. Devolve None quando ela é igual ao modelo (o contrato volta a seguir o modelo)."""
    if not isinstance(items, list):
        raise AreaRecordError("Não entendi as cláusulas enviadas. Atualize a página e tente de novo.")
    if len(items) > MAX_CLAUSES:
        raise AreaRecordError(f"O contrato pode ter até {MAX_CLAUSES} cláusulas.")
    base = {m["key"]: m for m in model(data)}
    out, seen = [], set()
    for raw in items:
        if not isinstance(raw, dict):
            continue
        key = re.sub(r"[^a-z0-9_-]", "", str(raw.get("key") or "").lower())[:40]
        if key in seen or (key in MODEL_TITLES and key not in base):
            continue
        title = _clean(raw.get("title"), 120)
        paras = _clean_paras(raw.get("paras"))
        if key in base:
            if not paras or (paras == base[key]["paras"] and (not title or title == base[key]["title"])):
                out.append({"key": key})
            else:
                out.append({"key": key, "title": title or base[key]["title"], "paras": paras})
        else:
            if not title:
                raise AreaRecordError("Dê um nome para cada cláusula escrita por vocês.")
            if not paras:
                raise AreaRecordError(f"A cláusula “{title}” está sem texto.")
            key = key if key.startswith("c-") else "c-" + secrets.token_hex(4)
            out.append({"key": key, "title": title, "paras": paras, "mine": True})
        seen.add(key)
    if not out:
        raise AreaRecordError("O contrato precisa de pelo menos uma cláusula.")
    if [x for x in out if set(x) != {"key"}] == [] and [x["key"] for x in out] == list(base):
        return None
    return out


def save(db: Session, scope: Any, c: AreaCession, data: dict, items: Any) -> bool:
    """Guarda as cláusulas do contrato. Contrato emitido volta para rascunho (devolve True); assinado não muda."""
    if c.status == "assinado":
        raise AreaRecordError("Este contrato já está assinado. Para mudar as cláusulas, use Renovar o contrato.")
    c.clauses = clean(data, items)
    reopened = c.status == "emitido"
    if reopened:
        c.status, c.issued_at = "rascunho", None
    db.flush()
    return reopened


# --------------------------------------------------------------------------- Minhas cláusulas


def list_mine(db: Session, scope: Any) -> list[AreaContractClause]:
    return _org_filter(db.query(AreaContractClause), AreaContractClause, scope).order_by(AreaContractClause.title, AreaContractClause.id).all()


def mine_dict(row: AreaContractClause) -> dict:
    return {"id": row.id, "title": row.title, "paras": list(row.paras or [])}


def save_mine(db: Session, scope: Any, title: Any, paras: Any, user_email: str = "", clause_id: Any = None) -> AreaContractClause:
    title = _clean(title, 120)
    paras = _clean_paras(paras)
    if not title:
        raise AreaRecordError("Dê um nome para a cláusula.")
    if not paras:
        raise AreaRecordError("Escreva o texto da cláusula.")
    row = get_mine(db, scope, clause_id) if clause_id else None
    if row is None:
        if len(list_mine(db, scope)) >= 200:
            raise AreaRecordError("Vocês já têm 200 cláusulas guardadas. Exclua alguma antes de guardar outra.")
        row = AreaContractClause(organization_id=_org(scope), created_by=user_email)
        db.add(row)
    row.title, row.paras = title, paras
    db.flush()
    return row


def get_mine(db: Session, scope: Any, clause_id: Any) -> AreaContractClause:
    try:
        cid = int(clause_id)
    except (TypeError, ValueError):
        cid = 0
    row = _org_filter(db.query(AreaContractClause), AreaContractClause, scope).filter(AreaContractClause.id == cid).first() if cid else None
    if row is None:
        raise AreaRecordError("Não achei essa cláusula. Atualize a página e tente de novo.")
    return row


def delete_mine(db: Session, scope: Any, clause_id: Any) -> None:
    db.delete(get_mine(db, scope, clause_id))
    db.flush()


# --------------------------------------------------------------------------- página do editor


def doc(data: dict) -> dict:
    """As partes fixas do documento (itens 1 a 4, abertura, foro e assinaturas), como no PDF."""
    from app.services import area_cession_pdf

    labels = data["labels"]
    many = len(data["grantors"]) > 1
    lessee = data["lessee"]
    person = lambda g: {"name": g.get("name", ""), "civil": g.get("marital_status") or "", "doc": g.get("document_label") or "", "address": g.get("address") or ""}  # noqa: E731
    return {
        "h1": f"{labels[1] if many else labels[3]} · proprietário{'s' if many else ''}", "h2": labels[2], "h4": f"Relação entre {labels[1].lower()} e {labels[2].lower()}",
        "grantors": [person(g) for g in data["grantors"]], "lessee": person(lessee),
        "property": {"name": data["property"]["name"], "location": data["property"]["location"],
                     "parcels": [{"registration": p.get("registration") or "", "office": p.get("office") or ""} for p in data["property"]["parcels"]]},
        "relation": [{"k": k, "v": v, "span": s} for k, v, s in area_cession_pdf.relation_cells(data)],
        "intro": area_cession_pdf.intro(data), "foro": area_cession_pdf.foro_text(data),
        "close": f"E, por estarem de acordo, as partes assinam este contrato em {len(data['grantors']) + 1} vias, na presença de duas testemunhas.",
        "where": (f"{area_cession_pdf.place_label(data['sign_place'])}, " if data["sign_place"] else "") + f"{_long_date(data['sign_date'])}.",
        "signers": [{"name": g.get("name", ""), "role": labels[3]} for g in data["grantors"]] + [{"name": lessee.get("name", ""), "role": labels[2]}],
    }


def payload(db: Session, scope: Any, data: dict, cession: dict, urls: dict, mode: str = "cession", base_label: str = "") -> dict:
    """O que a página de cláusulas precisa, para um contrato ou para o contrato padrão."""
    return {"mode": mode, "cession": cession, "urls": urls, "base_label": base_label or f"Modelo do SiSGeo · {data['labels'][0]}",
            "values": values(data), "tokens": tokens(data["kind"], data["labels"]),
            "model": model(data), "clauses": current(data), "mine": [mine_dict(r) for r in list_mine(db, scope)], "doc": doc(data)}


def editor(db: Session, scope: Any, c: AreaCession) -> dict:
    """Tudo o que a página de cláusulas de um contrato precisa."""
    from app.models.area_record import AreaProperty
    from app.services import area_cessions

    data = area_cessions.contract_data(db, scope, c)
    labels = data["labels"]
    prop = db.get(AreaProperty, c.property_id)
    owner_client = (c.grantors or [{}])[0].get("client_id") if c.grantors else None
    back_client = c.lessee_id or owner_client or (prop.client_id if prop else None)
    cession = {"id": c.id, "kind": c.kind, "kind_label": labels[0], "labels": list(labels), "status": c.status, "has_signed": bool(c.signed_at),
               "property": prop.name if prop else "", "lessee": data["lessee"].get("name") or c.lessee_name,
               "back": f"/sisgeo/clientes/{back_client}/contratos" if back_client else "/sisgeo/clientes",
               "subtitle": f"Contratos de {data['lessee'].get('name') or c.lessee_name} · {prop.name if prop else ''}",
               "title": f"Contrato de {labels[0].lower()} rural"}
    urls = {"save": f"/sisgeo/cessoes/{c.id}/clausulas/salvar", "preview": f"/sisgeo/cessoes/{c.id}/clausulas/previa"}
    return payload(db, scope, data, cession, urls, base_label=data.get("template_label") or "")
