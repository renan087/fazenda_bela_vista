"""python -m scripts.sisgeo_preparar_motor8 area.geojson [area2.geojson ...]"""
import argparse
import json
from pathlib import Path

from app.services import area_analysis as aa, area_seasons


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("areas", nargs="+", type=Path)
    args = parser.parse_args()
    for path in args.areas:
        raw = json.loads(path.read_text())
        geom = aa.describe_perimeter(raw.get("geometry", raw), source="")["geometry"]
        bounds = aa.geometry_bounds(geom)
        area_seasons.prepare(bounds, area_seasons.year())
        print(path.name, area_seasons.year(), "ok" if area_seasons.pack(bounds) else "sem dados")


if __name__ == "__main__":
    main()
