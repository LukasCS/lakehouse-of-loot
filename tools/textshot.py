"""Draw captured terminal text into a 1280x800 PNG (no browser needed)."""
from __future__ import annotations

import sys
import textwrap

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def text_png(text: str, dest: str, title: str = "", cols: int = 118, max_lines: int = 44) -> None:
    lines: list[str] = []
    for raw in text.splitlines():
        lines.extend(textwrap.wrap(raw, cols, replace_whitespace=False, drop_whitespace=False) or [""])
    if len(lines) > max_lines:
        lines = lines[: max_lines - 1] + [f"... ({len(lines) - max_lines + 1} more lines)"]
    fig = plt.figure(figsize=(12.8, 8.0), dpi=100)
    fig.patch.set_facecolor("#11151c")
    if title:
        fig.text(0.02, 0.965, title, color="#6cc4ff", family="DejaVu Sans", size=15, weight="bold", va="top")
    top = 0.92 if title else 0.97
    fig.text(0.02, top, "\n".join(lines), color="#e7ecf3", family="DejaVu Sans Mono", size=10.2, va="top", linespacing=1.32)
    fig.savefig(dest, facecolor=fig.get_facecolor())
    plt.close(fig)


if __name__ == "__main__":
    text_png(sys.stdin.read(), sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "")
