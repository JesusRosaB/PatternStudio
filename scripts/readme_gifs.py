"""Turn the frames that ``ui/screenshots.mjs`` recorded into the animations of the README.

    python scripts/readme_gifs.py      # writes docs/images/first-rule.gif and alerts-live.gif

It needs Pillow (``pip install pillow``), which PatternStudio itself does not use. Each frame is
shown for as long as it was on the screen; a frame equal to the one before only makes that one
longer. The pictures are made 960 pixels wide and share one palette of 128 colours, which keeps
each file below 3 MB.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from PIL import Image, ImageChops

ROOT = Path(__file__).resolve().parents[1]
NAMES = ("first-rule", "alerts-live")
WIDTH = 960
LAST_MS = 2500  # the last frame stays, so that the result can be read before it starts again


def frames(directory: Path) -> list[tuple[Image.Image, int]]:
    """The frames of one recording with how long each one shows, without repeats."""
    files = sorted(directory.glob("*.png"))
    if not files:
        raise SystemExit(f"no frames in {directory}: run ui/screenshots.mjs first")
    times = [int(f.stem.split("-")[1]) for f in files]
    found: list[tuple[Image.Image, int]] = []
    for n, path in enumerate(files):
        with Image.open(path) as raw:
            image = raw.convert("RGB")
        image = image.resize((WIDTH, round(image.height * WIDTH / image.width)), Image.LANCZOS)
        shown = times[n + 1] - times[n] if n + 1 < len(files) else LAST_MS
        if found and ImageChops.difference(found[-1][0], image).getbbox() is None:
            found[-1] = (found[-1][0], found[-1][1] + shown)
        else:
            found.append((image, shown))
    return found


def write(name: str, source: Path, out: Path) -> Path:
    shown = frames(source / name)
    # one palette for all frames, from a strip of all of them, so that colours do not flicker
    strip = Image.new("RGB", (WIDTH, sum(i.height for i, _ in shown)))
    y = 0
    for image, _ in shown:
        strip.paste(image, (0, y))
        y += image.height
    palette = strip.quantize(colors=128, method=Image.Quantize.MEDIANCUT)
    pictures = [i.quantize(palette=palette, dither=Image.Dither.NONE) for i, _ in shown]
    target = out / f"{name}.gif"
    pictures[0].save(
        target,
        save_all=True,
        append_images=pictures[1:],
        duration=[max(20, ms) for _, ms in shown],
        loop=0,
        optimize=True,
        disposal=1,
    )
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--frames", type=Path, default=ROOT / "ui" / "frames")
    parser.add_argument("--out", type=Path, default=ROOT / "docs" / "images")
    args = parser.parse_args()
    for name in NAMES:
        target = write(name, args.frames, args.out)
        print(f"{target.relative_to(ROOT).as_posix()}: {target.stat().st_size // 1024} KB")


if __name__ == "__main__":
    main()
