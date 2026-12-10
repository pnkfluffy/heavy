import argparse
import math
from pathlib import Path

try:
    from PIL import Image, ImageDraw, ImageFont
except ImportError:
    raise SystemExit("Install Pillow 12.1.1 to rebuild the Heavy logo.") from None


SCALE = 4
THEMES = {
    "dark": {"ink": "#F2F2F5", "pink": "#F5A0C5"},
    "light": {"ink": "#1B202A", "pink": "#AA265D"},
}
MARK = (
    (5, 15), (39, 15), (42, 18), (59, 18), (56, 24), (40, 31), (37, 39),
    (45, 44), (47, 50), (12, 50), (15, 44), (22, 39), (20, 32), (5, 28),
)


def ink_mask(font_path):
    text = "Heavy"
    font = ImageFont.truetype(str(font_path), 256)
    left, top, right, bottom = font.getbbox(text)
    ratio = min(334 * SCALE / (right - left), 121 * SCALE / (bottom - top))
    font = ImageFont.truetype(str(font_path), max(1, math.floor(256 * ratio)))
    left, top, right, bottom = font.getbbox(text)
    mask = Image.new("L", (right - left, bottom - top))
    ImageDraw.Draw(mask).text((-left, -top), text, font=font, fill=255)
    return mask.crop(mask.getbbox())


def draw_mark(image, theme, x, y, size):
    ImageDraw.Draw(image).polygon(
        [(x + px * size / 64, y + py * size / 64) for px, py in MARK],
        fill=theme["pink"],
    )


def svg_mark(theme):
    path = "L".join(f"{x} {y}" for x, y in MARK)
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64" role="img">\n'
        '  <title>Heavy mark</title>\n'
        f'  <path fill="{theme["pink"]}" d="M{path}Z"/>\n'
        '</svg>\n'
    )


def save_png(image, size, file):
    image.resize(size, Image.Resampling.BOX).save(file, format="PNG", compress_level=4)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--font", type=Path, required=True, help="path to Barlow-Bold.ttf")
    parser.add_argument("--out", type=Path, required=True, help="repository or scratch directory")
    args = parser.parse_args()
    logo = args.out / "assets/logo"
    dashboard = args.out / "dashboard"
    logo.mkdir(parents=True, exist_ok=True)
    dashboard.mkdir(parents=True, exist_ok=True)
    mask = ink_mask(args.font)

    for name, theme in THEMES.items():
        mark = Image.new("RGBA", (512 * SCALE, 512 * SCALE))
        draw_mark(mark, theme, 0, 0, 512 * SCALE)
        lockup = Image.new("RGBA", (512 * SCALE, 160 * SCALE))
        draw_mark(lockup, theme, 12 * SCALE, 13 * SCALE, 134 * SCALE)
        wordmark = Image.new("RGBA", mask.size, theme["ink"])
        wordmark.putalpha(mask)
        lockup.alpha_composite(wordmark, (156 * SCALE, round(85 * SCALE - mask.height / 2)))
        mark_svg = svg_mark(theme)
        (logo / f"heavy-mark-{name}.svg").write_text(mark_svg, encoding="utf-8")
        for width in (512, 64):
            save_png(mark, (width, width), logo / f"heavy-mark-{name}-{width}.png")
            save_png(lockup, (width, 5 * width // 16), logo / f"heavy-lockup-{name}-{width}.png")

        if name == "dark":
            (dashboard / "favicon.svg").write_text(mark_svg, encoding="utf-8")
            save_png(mark, (32, 32), dashboard / "favicon.png")


if __name__ == "__main__":
    main()
