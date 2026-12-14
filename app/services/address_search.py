"""Busca de endereço brasileiro por pedaço do nome da rua, por cidade ou pelo CEP.

Usa a nossa própria base, app/data/enderecos_br.sqlite.gz (origem e licença em app/data/ENDERECOS.md), sem depender de outro site.
Só o CEP que não está nela, por ser novo, é perguntado ao ViaCEP e à BrasilAPI."""

from __future__ import annotations

import gzip
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import unicodedata
from contextlib import closing
from math import cos, hypot, radians
from pathlib import Path

import httpx

from app.services.ibge_municipalities import list_brazil_states, list_municipalities_by_uf, resolve_municipality_coords

logger = logging.getLogger(__name__)
DATA = Path(__file__).resolve().parent.parent / "data" / "enderecos_br.sqlite.gz"

VIACEP = "https://viacep.com.br/ws"
TIMEOUT = 5.0
MAX_ITEMS = 6
MAX_BRAZIL = 12
_SKIP = {"de", "da", "do", "das", "dos", "e", "a", "o"}
_unpack = threading.Lock()
_TTL = 24 * 3600
_cache: dict[str, tuple[float, object]] = {}

_SHORT = {"av": "avenida", "aven": "avenida", "r": "rua", "pca": "praca", "pc": "praca", "trav": "travessa", "tv": "travessa", "rod": "rodovia", "al": "alameda", "estr": "estrada"}
_KINDS = {"rua", "avenida", "praca", "travessa", "rodovia", "alameda", "estrada", "caminho", "vila", "viela", "largo", "ladeira"}


class AddressServiceDown(Exception):
    """A consulta de endereços não respondeu."""


def _norm(text: str | None) -> str:
    plain = unicodedata.normalize("NFD", str(text or "")).encode("ascii", "ignore").decode()
    return " ".join(re.sub(r"[^a-z0-9]+", " ", plain.lower()).split())


def _base() -> Path:
    """Base aberta numa pasta temporária: descompacta só na primeira busca depois de cada publicação."""
    stat = DATA.stat()
    target = Path(tempfile.gettempdir()) / f"sisfarm-enderecos-{stat.st_size}-{int(stat.st_mtime)}.sqlite"
    if not target.exists():
        with _unpack:
            if not target.exists():
                handle, part = tempfile.mkstemp(dir=target.parent, prefix=target.stem)
                try:
                    with gzip.open(DATA, "rb") as packed, os.fdopen(handle, "wb") as out:
                        shutil.copyfileobj(packed, out, 1 << 20)
                    os.replace(part, target)  # outro processo pode estar fazendo o mesmo: vale o último, inteiro
                except BaseException:
                    Path(part).unlink(missing_ok=True)
                    raise
    return target


def warm() -> None:
    """Abre a base em segundo plano quando a pessoa abre o campo, para a primeira busca já sair rápida."""
    def run() -> None:
        try:
            _base()
        except (OSError, EOFError):
            logger.exception("Base de endereços não abriu")

    threading.Thread(target=run, daemon=True).start()


def _query(sql: str, args: tuple | list = ()) -> list[tuple]:
    try:
        with closing(sqlite3.connect(f"file:{_base()}?mode=ro&immutable=1", uri=True)) as db:
            return db.execute(sql, args).fetchall()
    except (OSError, EOFError, sqlite3.Error) as exc:
        logger.exception("Base de endereços não abriu")
        raise AddressServiceDown from exc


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
    ranged = {(_norm(r["logradouro"]), r.get("localidade"), r.get("uf")) for r in rows if parse_range(r.get("complemento"))}
    groups: dict[tuple, dict] = {}
    for r in rows:
        street = (_norm(r["logradouro"]), r.get("localidade"), r.get("uf"))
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
    rows = _query(_ROWS + " WHERE cep.cep = ?", (int(number),))
    data = _row(rows[0]) if rows else _cep_elsewhere(number)
    if not isinstance(data, dict) or data.get("erro") or not data.get("localidade"):
        return None
    item = city_item(data["localidade"], data.get("uf") or "", data.get("cep") or f"{number[:5]}-{number[5:]}")
    item["street"] = data.get("logradouro") or ""
    item["ranges"][0]["district"] = data.get("bairro") or ""
    return item


def _cep_elsewhere(number: str) -> dict | None:
    """CEP que ainda não está na nossa base."""
    try:
        return _fetch(number)
    except AddressServiceDown:
        from app.services.coffee_buyers import lookup_cep

        other = lookup_cep(number)
        if not other:
            raise
        return {"cep": f"{number[:5]}-{number[5:]}", "logradouro": other["street"], "bairro": other["district"], "localidade": other["city"], "uf": other["state"]}


_ROWS = """SELECT cep.cep, street.name, cep.extra, district.name, city.name, city.uf FROM cep
    JOIN city ON city.id = cep.city LEFT JOIN street ON street.id = cep.street LEFT JOIN district ON district.id = cep.district"""


def _row(row: tuple) -> dict:
    cep = f"{row[0]:08d}"
    return {"cep": f"{cep[:5]}-{cep[5:]}", "logradouro": row[1] or "", "complemento": row[2] or "", "bairro": row[3] or "", "localidade": row[4], "uf": row[5]}


def _asked(term: str) -> list[str]:
    """Palavras que a rua precisa ter. O tipo (rua, avenida) fica de fora: muita gente troca um pelo outro."""
    words = [_SHORT.get(w, w) for w in _norm(term).split()]
    return [w for w in words if w not in _KINDS and w not in _SKIP]


def _named(asked: list[str]) -> tuple[str, list[str]]:
    """Consulta dos nomes de rua que têm todas as palavras, mesmo escritas pela metade."""
    part = "SELECT street FROM word WHERE word >= ? AND word < ?"
    return " INTERSECT ".join([part] * len(asked)), [x for w in asked for x in (w, w + "~")]


def _exact(term: str):
    """Ordem de um nome de rua: igual ao digitado, começando igual, e o resto."""
    words = [_SHORT.get(w, w) for w in _norm(term).split()]
    full, bare = " ".join(words), " ".join(w for w in words if w not in _KINDS)

    def rank(street: str) -> int:
        have = _norm(street)
        name = " ".join(w for w in have.split() if w not in _KINDS)
        return 0 if have == full else 1 if name == bare else 2 if name.startswith(bare) else 3

    return rank


def by_street(term: str, city: str, uf: str) -> list[dict]:
    """Ruas da cidade com esse pedaço de nome. Sem nenhuma, e em cidade de CEP único, devolve a própria cidade com o CEP."""
    if len(_norm(term)) < 3 or not city or not uf:
        return []
    asked = _asked(term)
    if asked:
        names, args = _named(asked)
        rows = _query(f"{_ROWS} WHERE cep.street IN ({names}) AND city.name = ? AND city.uf = ? AND cep.cep % 1000 < 900 LIMIT 2000", [*args, city, uf])
        if items := _group([_row(r) for r in rows]):
            rank = _exact(term)
            return sorted(items, key=lambda i: (rank(i["street"]), _norm(i["street"])))
    cep = city_cep(city, uf)
    return [city_item(city, uf, cep)] if cep else []


def city_cep(city: str, uf: str) -> str:
    """CEP geral da cidade; vazio quando cada rua tem o seu."""
    rows = _query("SELECT cep FROM city WHERE name = ? AND uf = ? AND cep IS NOT NULL", (city, uf))
    return f"{rows[0][0]:08d}"[:5] + "-" + f"{rows[0][0]:08d}"[5:] if rows else ""


def in_brazil(term: str, city: str = "", uf: str = "", limit: int = MAX_BRAZIL) -> list[dict]:
    """Ruas com esse nome no país inteiro: nome igual primeiro, nas cidades mais perto da de partida e nas maiores."""
    asked = _asked(term)
    if len("".join(asked)) < 3:
        return []
    names, args = _named(asked)
    rows = _query(f"""SELECT DISTINCT street.id, street.name, city.id, city.lat, city.lng, city.size, city.name, city.uf FROM cep
        JOIN street ON street.id = cep.street JOIN city ON city.id = cep.city
        WHERE cep.street IN ({names}) AND cep.cep % 1000 < 900 LIMIT 40000""", args)
    start = resolve_municipality_coords(f"{city}, {uf}") if city and uf else None
    rank = _exact(term)
    ranks = {r[0]: rank(r[1]) for r in rows}

    def near(row: tuple) -> tuple:
        if not start or row[3] is None:
            return ranks[row[0]], 999.0
        return ranks[row[0]], hypot(row[3] - start[0], (row[4] - start[1]) * cos(radians(start[0])))

    # Metade da lista são as cidades mais perto, o resto as maiores do país; cada cidade aparece uma vez.
    best: list[tuple] = []
    used: set[int] = set()
    for key, room in ((near, limit // 2 if start else 0), (lambda r: (ranks[r[0]], -(r[5] or 0)), limit)):
        for row in sorted(rows, key=key):
            if len(best) >= room:
                break
            if row[2] not in used:
                used.add(row[2])
                best.append(row)
    if not best:
        return []
    where = " OR ".join(["(cep.street = ? AND cep.city = ?)"] * len(best))
    items = _group([_row(r) for r in _query(f"{_ROWS} WHERE cep.cep % 1000 < 900 AND ({where})", [x for r in best for x in (r[0], r[2])])])
    place = {(_norm(r[1]), r[6], r[7]): n for n, r in reversed(list(enumerate(best)))}
    out, count = [], {}
    for item in sorted(items, key=lambda i: place.get((_norm(i["street"]), i["city"], i["state"]), limit)):
        spot = (item["city"], item["state"])
        count[spot] = count.get(spot, 0) + 1
        if count[spot] == 1:  # a mesma rua em outros bairros aparece quando a pessoa escreve a cidade
            out.append(item)
    return out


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


def search(text: str, city: str = "", uf: str = "", brazil: bool = False) -> dict:
    """Sugestões para o que a pessoa digitou. `city`/`uf` é a cidade de partida; uma cidade escrita no texto vale mais.

    `brazil` acrescenta as ruas com esse nome no resto do país, quando a pessoa não escreveu a cidade.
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
    if not written and not is_city:
        streets, general = [i for i in items if i["street"]], [i for i in items if not i["street"]]
        known = {(_norm(i["street"]), i["city"], i["state"]) for i in streets}
        far = [i for i in in_brazil(street, city, uf) if (_norm(i["street"]), i["city"], i["state"]) not in known] if brazil else []
        items = streets[:MAX_ITEMS - 1] + far
        items = items[:(MAX_BRAZIL if far else MAX_ITEMS) - len(general)] + general
    places = [c for c in named_cities[:3] if not any(not i["street"] and (i["city"], i["state"]) == (c["city"], c["state"]) for i in items)]
    if places and items and not items[0]["street"] and _norm(items[0]["city"]) != _norm(places[0]["city"]):
        items = []  # digitou o nome de uma cidade: o CEP geral da cidade de partida só confundiria
    here = bool(items) and not items[0]["street"] and _norm(items[0]["city"]) == _norm(named_cities[0]["city"]) if is_city else False
    items = (places[:1] + items + places[1:]) if is_city and not here else items + places
    return {**out, "items": items[:MAX_BRAZIL if brazil else MAX_ITEMS], "typed": street, "city": city, "state": uf, "need_city": not city and not items}
