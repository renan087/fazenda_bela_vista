"""Sincroniza e indexa os Dados Abertos do CAFIR (Receita Federal) em 256 shards compactados.

Uso:
    # 1) Gerar índice local apenas da Bahia (teste rápido):
    python scripts/sync_cafir_index.py --lote D61201 --ufs BA --out /tmp/cafir_index

    # 2) Gerar índice do Brasil inteiro e enviar para o Cloudflare R2:
    python scripts/sync_cafir_index.py --lote D61201 --out /tmp/cafir_index --upload-r2
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import httpx

from app.core.config import get_settings
from app.services import area_vision as av
from app.services import cafir_lookup as cl

ALL_PARTS = (
    "AC01", "AL01", "AM01", "AP01",
    "BA01", "BA02", "BA03", "BA04", "BA05",
    "CE01", "DF01", "ES01", "GO01", "MA01",
    "MG01", "MG02", "MG03", "MS01", "MT01",
    "PA01", "PB01", "PE01", "PI01",
    "PR01", "PR02", "RJ01", "RN01", "RO01", "RR01",
    "RS01", "RS02", "RS03", "SC01", "SC02", "SE01",
    "SP01", "SP02", "TO01",
)

HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"}


def detect_latest_lote(client: httpx.Client) -> str:
    """Consulta o WebDAV público da RFB via PROPFIND e descobre o lote mais recente (ex.: D61201)."""
    resp = client.request("PROPFIND", f"{cl.CAFIR_WEBDAV_BASE}/", headers={**HEADERS, "Depth": "1"})
    resp.raise_for_status()
    root = ET.fromstring(resp.text)
    lotes: set[str] = set()
    for el in root.iter():
        if el.tag.endswith("href") and el.text and "K34313UF." in el.text:
            fname = el.text.rsplit("/", 1)[-1]
            parts = fname.split(".")
            if len(parts) >= 4 and parts[1].startswith("D"):
                lotes.add(parts[1])
    if not lotes:
        raise RuntimeError("Não foi possível identificar nenhum lote K34313UF no WebDAV da Receita Federal.")
    return sorted(lotes)[-1]


def build_index(lote: str, parts: list[str], out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    shards: dict[str, dict[str, dict]] = {f"{i:02x}": {} for i in range(256)}
    total_lines = 0
    total_indexed = 0
    t0 = time.monotonic()

    with httpx.Client(timeout=httpx.Timeout(120.0, connect=15.0), follow_redirects=True, headers=HEADERS) as client:
        for idx, part in enumerate(parts, 1):
            url = f"{cl.CAFIR_WEBDAV_BASE}/K34313UF.{lote}.{part}.csv"
            pt0 = time.monotonic()
            part_count = 0
            with client.stream("GET", url) as resp:
                resp.raise_for_status()
                buf = b""
                for chunk in resp.iter_bytes(65536):
                    buf += chunk
                    while b"\n" in buf:
                        raw_line, buf = buf.split(b"\n", 1)
                        total_lines += 1
                        line = raw_line.decode("cp1252", errors="replace").rstrip("\r")
                        rec = cl.parse_cafir_line(line)
                        if rec is None:
                            continue
                        incra = rec["codigo_incra"]
                        sh = cl.shard_for_incra(incra)
                        prev = shards[sh].get(incra)
                        if prev is None or cl._record_priority(rec) > cl._record_priority(prev):
                            shards[sh][incra] = rec
                        part_count += 1
                if buf:
                    total_lines += 1
                    rec = cl.parse_cafir_line(buf.decode("cp1252", errors="replace").rstrip("\r"))
                    if rec is not None:
                        incra = rec["codigo_incra"]
                        sh = cl.shard_for_incra(incra)
                        prev = shards[sh].get(incra)
                        if prev is None or cl._record_priority(rec) > cl._record_priority(prev):
                            shards[sh][incra] = rec
                        part_count += 1
            print(f"[{idx}/{len(parts)}] {part}: {part_count:,} vínculos INCRA ({time.monotonic() - pt0:.1f}s)", flush=True)

    total_bytes = 0
    for sh, recs in shards.items():
        total_indexed += len(recs)
        blob = cl.encode_shard_bytes(recs)
        (out_dir / f"{sh}.tsv.gz").write_bytes(blob)
        total_bytes += len(blob)

    meta = {
        "lote": lote,
        "referencia": f"202{lote[1]}-{lote[2:4]}" if len(lote) == 6 and lote.startswith("D") else lote,
        "parts": parts,
        "total_lines": total_lines,
        "total_unique_incra": total_indexed,
        "shards": 256,
        "total_bytes": total_bytes,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "elapsed_s": round(time.monotonic() - t0, 1),
    }
    (out_dir / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Índice gerado em {out_dir}: {total_indexed:,} códigos INCRA únicos ({total_bytes / 1_048_576:.1f} MB) em {meta['elapsed_s']}s")
    return meta


def upload_to_r2(out_dir: Path) -> None:
    settings = get_settings()
    s3 = av._r2_client(settings)
    bucket = av._r2_bucket_name(settings)
    if s3 is None or not bucket:
        raise RuntimeError("Cloudflare R2 não está configurado nas variáveis de ambiente (R2_*).")
    prefix = cl._r2_prefix(settings)
    files = sorted(out_dir.glob("*.tsv.gz")) + [out_dir / "meta.json"]
    for idx, fpath in enumerate(files, 1):
        key = f"{prefix}/{fpath.name}"
        ctype = "application/json" if fpath.suffix == ".json" else "application/gzip"
        s3.put_object(Bucket=bucket, Key=key, Body=fpath.read_bytes(), ContentType=ctype)
        if idx % 32 == 0 or idx == len(files):
            print(f"Upload R2: {idx}/{len(files)} arquivos ({key})", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera índice compacto do CAFIR (Receita Federal) por código INCRA.")
    parser.add_argument("--lote", default="auto", help="Código do lote RFB (ex.: D61201) ou 'auto'.")
    parser.add_argument("--ufs", default="", help="Lista de UFs separadas por vírgula (ex.: BA,MG). Vazio = Brasil inteiro.")
    parser.add_argument("--out", default="/tmp/cafir_index", help="Diretório de saída dos shards.")
    parser.add_argument("--upload-r2", action="store_true", help="Envia os shards gerados para o Cloudflare R2.")
    args = parser.parse_args()

    lote = args.lote
    if lote == "auto":
        with httpx.Client(timeout=30.0, follow_redirects=True, headers=HEADERS) as client:
            lote = detect_latest_lote(client)
        print(f"Lote mais recente detectado: {lote}", flush=True)

    ufs = {u.strip().upper() for u in args.ufs.split(",") if u.strip()}
    parts = [p for p in ALL_PARTS if not ufs or p[:2] in ufs]
    if not parts:
        raise SystemExit("Nenhuma UF válida selecionada.")

    out_dir = Path(args.out)
    build_index(lote, parts, out_dir)
    if args.upload_r2:
        upload_to_r2(out_dir)


if __name__ == "__main__":
    main()
