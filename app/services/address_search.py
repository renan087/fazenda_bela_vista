"""Busca de endereço brasileiro por pedaço do nome da rua, por cidade ou pelo CEP (ViaCEP, com a BrasilAPI de reserva no CEP)."""

from __future__ import annotations

import re
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import httpx

from app.services.ibge_municipalities import list_brazil_states, list_municipalities_by_uf

VIACEP = "https://viacep.com.br/ws"
TIMEOUT = 5.0
MAX_ITEMS = 6
MAX_OTHERS = 4
_TTL = 24 * 3600
_cache: dict[str, tuple[float, object]] = {}

_SHORT = {"av": "avenida", "aven": "avenida", "r": "rua", "pca": "praca", "pc": "praca", "trav": "travessa", "tv": "travessa", "rod": "rodovia", "al": "alameda", "estr": "estrada"}
_KINDS = {"rua", "avenida", "praca", "travessa", "rodovia", "alameda", "estrada", "caminho", "vila", "viela", "largo", "ladeira"}


class AddressServiceDown(Exception):
    """A consulta de endereços não respondeu."""


def _norm(text: str | None) -> str:
    plain = unicodedata.normalize("NFD", str(text or "")).encode("ascii", "ignore").decode()
    return " ".join(re.sub(r"[^a-z0-9]+", " ", plain.lower()).split())


def _fetch(path: str):
    """Resposta do ViaCEP, guardada por um dia. Levanta AddressServiceDown quando o serviço falha."""
    now = time.time()
    hit = _cache.get(path)
    if hit and now - hit[0] < _TTL:
        return hit[1]
    try:
        response = httpx.get(f"{VIACEP}/{path}/json/", timeout=TIMEOUT)
        if response.status_code == 400:  # endereço que o serviço não aceita: o mesmo que não achar
            return None
        response.raise_for_status()
        data = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise AddressServiceDown from exc
    if len(_cache) > 800:
        _cache.clear()
    _cache[path] = (now, data)
    return data


def parse_range(text: str | None) -> dict | None:
    """"de 500 a 1840 - lado par" → {"from": 500, "to": 1840, "side": "par"}. None quando não é uma faixa de números."""
    raw = str(text or "").strip().lower()
    if not raw:
        return None
    side = "par" if re.search(r"lado par\b", raw) else "impar" if re.search(r"lado [íi]mpar\b", raw) else ""
    body = re.split(r"\s+-\s+lado", raw)[0].strip()
    pair = r"(\d+)(?:/(\d+))?"
    if m := re.fullmatch(rf"até {pair}", body):
        low, high = 0, int(m[2] or m[1])
    elif m := re.fullmatch(rf"de {pair} ao fim", body):
        low, high = int(m[1]), None
    elif m := re.fullmatch(rf"de {pair} a {pair}", body):
        low, high = int(m[1]), int(m[4] or m[3])
    elif re.fullmatch(r"-?\s*lado (par|[íi]mpar)", raw):
        low, high = 0, None
    else:
        return None
    label = f"até {high}" if not low and high else f"de {low} a {high}" if high else f"de {low} ao fim" if low else ""
    if side:
        label = ", ".join(filter(None, [label, "par" if side == "par" else "ímpar"]))
    return {"from": low, "to": high, "side": side, "label": label}


def _group(rows: list[dict]) -> list[dict]:
    """Uma linha por rua: os CEPs por faixa de número ficam juntos; CEP de prédio ou empresa fica de fora."""
    rows = [r for r in rows if r.get("cep") and not r.get("erro") and r.get("logradouro") and not r.get("unidade")]
    ranged = {_norm(r["logradouro"]) for r in rows if parse_range(r.get("complemento"))}
    groups: dict[tuple, dict] = {}
    for r in rows:
        street = _norm(r["logradouro"])
        span = parse_range(r.get("complemento"))
        if street in ranged and not span:
            continue
        key = (street, "") if span else (street, r["cep"])
        item = groups.setdefault(key, {"street": r["logradouro"], "city": r.get("localidade") or "", "state": r.get("uf") or "", "ranges": []})
        item["ranges"].append({"cep": r["cep"], "district": r.get("bairro") or "", **(span or {"from": 0, "to": None, "side": "", "label": ""})})
    for item in groups.values():
        item["ranges"].sort(key=lambda x: (x["from"], x["cep"]))
    return list(groups.values())


def city_item(city: str, uf: str, cep: str = "") -> dict:
    return {"street": "", "city": city, "state": uf, "ranges": [{"cep": cep, "district": "", "from": 0, "to": None, "side": "", "label": ""}] if cep else []}


def by_cep(cep: str) -> dict | None:
    number = re.sub(r"\D", "", str(cep or ""))
    if len(number) != 8:
        return None
    try:
        data = _fetch(number)
    except AddressServiceDown:
        from app.services.coffee_buyers import lookup_cep

        other = lookup_cep(number)
        if not other:
            raise
        data = {"cep": f"{number[:5]}-{number[5:]}", "logradouro": other["street"], "bairro": other["district"], "localidade": other["city"], "uf": other["state"]}
    if not isinstance(data, dict) or data.get("erro") or not data.get("localidade"):
        return None
    item = city_item(data["localidade"], data.get("uf") or "", data.get("cep") or f"{number[:5]}-{number[5:]}")
    item["street"] = data.get("logradouro") or ""
    item["ranges"][0]["district"] = data.get("bairro") or ""
    return item


def by_street(term: str, city: str, uf: str) -> list[dict]:
    """Ruas da cidade com esse pedaço de nome. Em cidade de CEP único, devolve a própria cidade com o CEP."""
    words = [_SHORT.get(w, w) for w in _norm(term).split()]
    text = " ".join(words)
    if len(text) < 3 or not city or not uf:
        return []
    rows = _fetch(f"{quote(uf)}/{quote(city)}/{quote(text)}") or []
    rows = rows if isinstance(rows, list) else []
    items = _group(rows)
    if not items:
        whole = next((r for r in rows if r.get("cep") and not r.get("logradouro")), None)
        return [city_item(whole.get("localidade") or city, whole.get("uf") or uf, whole["cep"])] if whole else []
    asked = [w for w in words if w not in _KINDS] or words

    def rank(item: dict) -> tuple:
        have = _norm(item["street"]).split()
        return (sum(not any(h.startswith(w) for h in have) for w in asked), _norm(item["street"]))

    return sorted(items, key=rank)


def city_cep(city: str, uf: str) -> str:
    """CEP geral da cidade; vazio quando cada rua tem o seu."""
    rows = _fetch(f"{quote(uf)}/{quote(city)}/rua") or []
    return next((r["cep"] for r in rows if r.get("cep") and not r.get("logradouro")), "") if isinstance(rows, list) else ""


def _states() -> dict[str, str]:
    return {s["uf"]: s["name"] for s in list_brazil_states()}


def split_city(text: str, uf: str = "") -> tuple[str, str]:
    """"Planalto, BA" ou "vitoria da conquista" → (nome oficial, UF). Sem UF, vale só nome único ou do estado de preferência."""
    words = _norm(text).split()
    if not words:
        return "", ""
    states = _states()
    given = words[-1].upper() if len(words) > 1 and words[-1].upper() in states else ""
    name = " ".join(words[:-1] if given else words)
    found = [(c, s) for s in ([given] if given else states) for c in list_municipalities_by_uf(s) if _norm(c) == name]
    near = [f for f in found if f[1] == uf]
    return near[0] if near else found[0] if len(found) == 1 else ("", "")


def cities(text: str, uf: str = "", limit: int = MAX_ITEMS) -> list[dict]:
    words = _norm(text).split()
    if len(" ".join(words)) < 3:
        return []
    states = _states()
    given = words[-1].upper() if len(words) > 1 and words[-1].upper() in states else ""
    name = " ".join(words[:-1] if given else words)
    found = [(c, s) for s in ([given] if given else states) for c in list_municipalities_by_uf(s) if _norm(c).startswith(name)]
    found.sort(key=lambda f: (_norm(f[0]) != name, f[1] != uf, _norm(f[0])))
    return [city_item(c, s) for c, s in found[:limit]]


def _elsewhere(term: str, places: list[tuple[str, str]]) -> list[dict]:
    """Ruas com esse nome nas outras cidades conhecidas, duas por cidade. Cidade que não responde fica de fora."""
    def look(place: tuple[str, str]) -> list[dict]:
        try:
            return [i for i in by_street(term, *place) if i["street"]][:2]
        except AddressServiceDown:
            return []

    if not places:
        return []
    with ThreadPoolExecutor(max_workers=MAX_OTHERS) as pool:
        return [item for items in pool.map(look, places[:MAX_OTHERS]) for item in items]


def search(text: str, city: str = "", uf: str = "", others: list[tuple[str, str]] | None = None) -> dict:
    """Sugestões para o que a pessoa digitou. `city`/`uf` é a cidade de partida; uma cidade escrita no texto vale mais.

    `others` são as demais cidades conhecidas: entram quando a cidade de partida não tem a rua e a pessoa não escreveu a cidade.
    Cidade de CEP único responde o CEP geral a qualquer rua, por isso ele fica depois das ruas achadas.

    {"items": [...], "number": "1200", "typed": "Rua Bolívia", "city": "…", "state": "BA", "need_city": False}"""
    text = " ".join(str(text or "").split())[:160]
    digits = re.sub(r"\D", "", text)
    out = {"items": [], "number": "", "typed": "", "city": city, "state": uf, "need_city": False}
    if re.fullmatch(r"[\d\s.-]+", text):
        item = by_cep(digits) if len(digits) == 8 else None
        return {**out, "items": [item] if item else []}
    street, written = text, False
    if "," in text:  # "Rua Bolívia, Vitória da Conquista" ou "Rua Bolívia, 120"
        head, tail = (p.strip() for p in text.split(",", 1))
        for part in (tail, tail.split(",")[-1]):
            named = split_city(part, uf)
            if named[0]:
                break
        if named[0]:
            street, (city, uf), written = head, named, True
            if m := re.match(r"(\d{1,6})\b", tail):
                out["number"] = m[1]
    m = re.fullmatch(r"(.*?[^\W\d]{3,}.*?)[\s,]+(?:n[º°o.]?\s*)?(\d{1,6})", street)
    if m and not set(_norm(m[1]).split()) <= (_KINDS | set(_SHORT)):  # "Olívia Flores 1200", mas não "Rua 15"
        street, out["number"] = m[1].strip(" ,"), m[2]
    items = by_street(street, city, uf) if city else []
    if not any(i["street"] for i in items):  # a cidade pode ter vindo no fim, sem vírgula
        words = _norm(street).split()
        for k in range(1, len(words)):
            named = split_city(" ".join(words[k:]), uf)
            if named[0] and (named != (city, uf) or not items):
                other = by_street(" ".join(words[:k]), *named)
                # "Fazenda Boa Esperança" não é a cidade Esperança: sem rua achada, só vale com a UF escrita.
                if any(i["street"] for i in other) or (other and words[-1].upper() in _states()):
                    items, (city, uf), written = other, named, True
                    raw = street.split()
                    street = " ".join(raw[:k]) if len(raw) == len(words) else " ".join(words[:k])
                break
    named_cities = cities(text, uf, 4)
    is_city = bool(named_cities) and _norm(named_cities[0]["city"]) in (_norm(text), _norm(re.sub(r"[\s,]+\w\w$", "", text)))
    if not written and not is_city and not any(i["street"] for i in items):
        items = _elsewhere(street, [o for o in others or [] if o != (city, uf)]) + items
    places = [c for c in named_cities[:3] if not any(not i["street"] and (i["city"], i["state"]) == (c["city"], c["state"]) for i in items)]
    if places and items and not items[0]["street"] and _norm(items[0]["city"]) != _norm(places[0]["city"]):
        items = []  # digitou o nome de uma cidade: o CEP geral da cidade de partida só confundiria
    here = bool(items) and not items[0]["street"] and _norm(items[0]["city"]) == _norm(named_cities[0]["city"]) if is_city else False
    items = (places[:1] + items + places[1:]) if is_city and not here else items + places
    return {**out, "items": items[:MAX_ITEMS], "typed": street, "city": city, "state": uf, "need_city": not city and not items}
