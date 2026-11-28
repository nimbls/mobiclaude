"""Рисует иконки PWA без внешних библиотек: static/icon-192.png, icon-512.png, badge-96.png.

Иконка — звёздочка в стиле Claude на фоне акцентного цвета; badge — та же звёздочка белым
на прозрачном (Android красит её сам и показывает в строке состояния).
Запуск: python3 make_icons.py
"""
import math
import struct
import zlib
from pathlib import Path

STATIC = Path(__file__).parent / "static"
ACCENT = (0xD9, 0x77, 0x4C)


def png(path: Path, size: int, pixels) -> None:
    raw = b"".join(b"\0" + bytes(c for x in range(size) for c in pixels(x, y)) for y in range(size))
    chunk = lambda t, d: struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d))
    data = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
    data += chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b"")
    path.write_bytes(data)


def star(x: float, y: float, size: int, scale: float) -> float:
    """Покрытие точки звёздочкой (0..1): 6 лучей-капсул из центра, сглаживание по краю."""
    c = size / 2
    dx, dy = x + 0.5 - c, y + 0.5 - c
    r_len, r_w = size * 0.33 * scale, size * 0.036 * scale
    best = 1e9
    for k in range(6):
        a = math.pi * k / 6
        ux, uy = math.cos(a), math.sin(a)
        t = max(-r_len, min(r_len, dx * ux + dy * uy))
        best = min(best, math.hypot(dx - t * ux, dy - t * uy))
    return max(0.0, min(1.0, r_w - best + 0.5))


def rounded(x: int, y: int, size: int, radius: float) -> float:
    """Покрытие скруглённым квадратом (маскируемая иконка Android обрежет углы сама)."""
    cx = min(max(x + 0.5, radius), size - radius)
    cy = min(max(y + 0.5, radius), size - radius)
    return max(0.0, min(1.0, radius - math.hypot(x + 0.5 - cx, y + 0.5 - cy) + 0.5))


def icon(size: int):
    def px(x, y):
        s = star(x, y, size, 1.0)
        bg = rounded(x, y, size, size * 0.18)
        r, g, b = (round(ACCENT[i] * (1 - s) + 255 * s) for i in range(3))
        return r, g, b, round(255 * bg)
    return px


def badge(size: int):
    return lambda x, y: (255, 255, 255, round(255 * star(x, y, size, 1.35)))


if __name__ == "__main__":
    png(STATIC / "icon-192.png", 192, icon(192))
    png(STATIC / "icon-512.png", 512, icon(512))
    png(STATIC / "badge-96.png", 96, badge(96))
    print("ok")
