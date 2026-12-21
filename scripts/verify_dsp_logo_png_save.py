"""VERIFY DSP-LOGO-PNG-SAVE — salvar folha não pinta fundo branco na logo.

JPEG no save achatava PNG transparente em branco (quadrado na prévia).
Pet/ingrediente já gravavam PNG; a logo ainda ia em JPEG.

Run: python scripts/verify_dsp_logo_png_save.py
"""
from __future__ import annotations

from io import BytesIO
from pathlib import Path

from PIL import Image, ImageDraw

ROOT = Path(__file__).resolve().parents[1]
STUDIO = ROOT / "produtos/templates/produtos/dispenser_a6_studio.html"
CSS = ROOT / "produtos/static/produtos/dispenser-a6/dispenser.css"


def compress_like(im: Image.Image, mime: str, max_side: int = 480) -> Image.Image:
    im = im.convert("RGBA")
    w, h = im.size
    scale = min(1, max_side / max(w, h))
    cw = max(1, round(w * scale))
    ch = max(1, round(h * scale))
    resized = im.resize((cw, ch), Image.Resampling.BILINEAR)
    if mime == "image/png":
        out = Image.new("RGBA", (cw, ch), (0, 0, 0, 0))
        out.paste(resized, (0, 0), resized)
        return out
    canvas = Image.new("RGB", (cw, ch), (255, 255, 255))
    canvas.paste(resized.convert("RGB"), (0, 0), resized)
    buf = BytesIO()
    canvas.save(buf, format="JPEG", quality=80)
    buf.seek(0)
    return Image.open(buf).convert("RGBA")


def make_logo() -> Image.Image:
    im = Image.new("RGBA", (200, 120), (0, 0, 0, 0))
    d = ImageDraw.Draw(im)
    d.ellipse((40, 20, 160, 100), fill=(220, 80, 40, 255))
    return im


def main() -> None:
    fails = 0

    def check(cond: bool, msg: str) -> None:
        nonlocal fails
        if cond:
            print("OK  ", msg)
        else:
            fails += 1
            print("FAIL", msg)

    src = STUDIO.read_text(encoding="utf-8")
    css = CSS.read_text(encoding="utf-8")
    check(
        'compressDataUrl(logo.dataUrl, 480, 0.8, "image/png")' in src,
        "snapshotSheet comprime logo em PNG",
    )
    check(
        'compressDataUrl(logo.dataUrl, 480, 0.8);' not in src,
        "save da logo não usa JPEG padrão",
    )
    check('type || "image/png"' in src, "upload de logo default PNG")
    check("drop-shadow" not in css.split(".dsp-brand-logo")[1][:500], "logo sem drop-shadow na tela")

    logo = make_logo()
    check(logo.getpixel((2, 2))[3] == 0, "logo sintética tem canto transparente")
    jpeg = compress_like(logo, "image/jpeg")
    png = compress_like(logo, "image/png")
    check(jpeg.getpixel((2, 2))[:3] == (255, 255, 255), "JPEG antigo pintava canto de branco")
    check(jpeg.getpixel((2, 2))[3] == 255, "JPEG antigo canto opaco (quadrado)")
    check(png.getpixel((2, 2))[3] == 0, "PNG novo mantém canto transparente")
    cx, cy = png.size[0] // 2, png.size[1] // 2
    check(png.getpixel((cx, cy))[3] == 255, "PNG novo mantém o desenho")

    print("---")
    print("FAILS", fails)
    if fails:
        raise SystemExit(1)
    print("VERIFY_OK DSP-LOGO-PNG-SAVE")


if __name__ == "__main__":
    main()
