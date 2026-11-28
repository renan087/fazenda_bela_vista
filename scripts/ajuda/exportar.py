"""Converte os quadros reais em capturas WebP e GIFs compactos com chamadas visuais."""
from collections import defaultdict
import json
from pathlib import Path
import sys

from PIL import Image, ImageDraw, ImageFont

root = Path(__file__).resolve().parents[2] / "docs/ajuda/midias"


def annotated(frame):
    source = Image.open(frame["image"]).convert("RGB")
    b = frame["box"]
    # Mantém o controle e os campos vizinhos legíveis em telas pequenas.
    w, h = min(900, source.width), min(560, source.height)
    x = max(0, min(source.width - w, round(b["x"] + b["width"] / 2 - w / 2)))
    y = max(0, min(source.height - h, round(b["y"] + b["height"] / 2 - h / 2)))
    canvas = Image.new("RGB", (w, h + 48), "#1b483c")
    canvas.paste(source.crop((x, y, x + w, y + h)), (0, 0))
    draw = ImageDraw.Draw(canvas)
    left, top = max(4, b["x"]-x-3), max(4, b["y"]-y-3)
    right, bottom = min(w-5, b["x"]+b["width"]-x+3), min(h-5, b["y"]+b["height"]-y+3)
    draw.rounded_rectangle((left, top, right, bottom), radius=6, outline="#a8410b", width=4)
    # Seta ao lado do campo destacado sem encobrir o texto.
    cy = (top+bottom)/2
    if left >= 48:
        tip, direction = left-2, -1
    else:
        tip, direction = right+2, 1
    if 0 <= tip+direction*32 < w:
        draw.polygon([(tip,cy),(tip+direction*16,cy-10),(tip+direction*16,cy-4),
                      (tip+direction*32,cy-4),(tip+direction*32,cy+4),
                      (tip+direction*16,cy+4),(tip+direction*16,cy+10)],fill="#a8410b")
    font = ImageFont.load_default(size=21)
    draw.text((18,h+10),frame["caption"],font=font,fill="white")
    return canvas


def main(folder):
    sequences = defaultdict(list)
    for frame in json.loads((folder/"frames.json").read_text()):
        destination = root/frame["slug"]
        destination.mkdir(parents=True,exist_ok=True)
        image = annotated(frame)
        if frame.get("photo"):
            image.save(destination/frame["photo"],quality=85,method=6)
        if frame["file"]:
            sequences[destination/frame["file"]].append(image.quantize(colors=160,method=Image.Quantize.MEDIANCUT))
    for path, images in sequences.items():
        images[0].save(path, save_all=True, append_images=images[1:], duration=1750,
                       loop=0, optimize=True, disposal=2)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
