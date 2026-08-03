# -*- coding: utf-8 -*-
"""Генератор PNG-иконок Skoll Trading (чистый stdlib: zlib + struct).

Рендерит геометрического волка (тот же дизайн, что в static/favicon.svg)
в PNG: icon-180.png (apple-touch-icon), icon-192.png, icon-512.png (PWA).
Внешних зависимостей нет — только стандартная библиотека.

Запуск:  python make_icons.py
"""
import os
import struct
import zlib

CANVAS = 512.0
RADIUS = 96            # скругление фонового тайла
GRAD_X0, GRAD_X1 = 130.0, 382.0  # зона градиента волка по X

GRAD_STOPS = [(0.0, (251, 146, 60)), (0.5, (244, 63, 94)), (1.0, (168, 85, 247))]
BG_STOPS = [(0.0, (13, 17, 23)), (1.0, (35, 42, 59))]


def lerp(a, b, t):
    return tuple(round(a[i] + (b[i] - a[i]) * t) for i in range(3))


def grad_at(stops, t):
    t = max(0.0, min(1.0, t))
    for i in range(len(stops) - 1):
        t0, c0 = stops[i]
        t1, c1 = stops[i + 1]
        if t <= t1:
            span = (t1 - t0) if t1 > t0 else 1.0
            return lerp(c0, c1, (t - t0) / span)
    return stops[-1][1]


# (имя, точки, тип заливки, параметр) — порядок = painter's algorithm
SHAPES = [
    ("ear_l",   [(156, 168), (196, 56), (248, 146)],          "grad", None),
    ("ear_r",   [(264, 146), (316, 56), (356, 168)],          "grad", None),
    ("face",    [(156, 168), (356, 168), (362, 320),
                 (256, 398), (150, 320)],                     "grad", None),
    ("ear_in_l",[(166, 168), (196, 74), (238, 148)],          "solid", (124, 58, 237)),
    ("ear_in_r",[(274, 148), (316, 74), (346, 168)],          "solid", (124, 58, 237)),
    ("crown",   [(156, 168), (356, 168), (344, 206),
                 (168, 206)],                                 "blend", 0.25),
    ("eye_l",   [(192, 234), (212, 228), (219, 248),
                 (198, 254)],                                 "solid", (255, 184, 77)),
    ("eye_r",   [(293, 228), (313, 234), (314, 254),
                 (294, 248)],                                 "solid", (255, 184, 77)),
    ("muzzle",  [(212, 292), (300, 292), (276, 362),
                 (236, 362)],                                 "solid", (109, 40, 217)),
    ("nose",    [(256, 384), (238, 352), (274, 352)],         "solid", (11, 14, 20)),
    ("cheek_l", [(150, 320), (134, 354), (172, 346)],         "grad", None),
    ("cheek_r", [(362, 320), (378, 354), (340, 346)],         "grad", None),
]


def edges_x(points, y):
    """X-пересечения рёбер полигона со сканирующей линией y."""
    xs = []
    n = len(points)
    for i in range(n):
        x1, y1 = points[i]
        x2, y2 = points[(i + 1) % n]
        if (y1 <= y < y2) or (y2 <= y < y1):
            xs.append(x1 + (y - y1) * (x2 - x1) / (y2 - y1))
    xs.sort()
    return xs


def inside_rounded_rect(px, py):
    if px < 0 or py < 0 or px > CANVAS or py > CANVAS:
        return False
    cx = min(max(px, RADIUS), CANVAS - RADIUS)
    cy = min(max(py, RADIUS), CANVAS - RADIUS)
    dx, dy = px - cx, py - cy
    return dx * dx + dy * dy <= RADIUS * RADIUS


def render(size, path):
    s = size / CANVAS
    img = bytearray(size * size * 4)

    def put(x, y, rgba):
        off = (y * size + x) * 4
        img[off:off + 4] = rgba

    for y in range(size):
        for x in range(size):
            px, py = (x + 0.5) / s, (y + 0.5) / s
            if inside_rounded_rect(px, py):
                bg = grad_at(BG_STOPS, py / CANVAS)
                put(x, y, bytes((bg[0], bg[1], bg[2], 255)))
            for name, pts, kind, param in SHAPES:
                xs = edges_x(pts, py)
                for k in range(0, len(xs) - 1, 2):
                    if xs[k] <= px <= xs[k + 1]:
                        if kind == "grad":
                            c = grad_at(GRAD_STOPS, (px - GRAD_X0) / (GRAD_X1 - GRAD_X0))
                            put(x, y, bytes((c[0], c[1], c[2], 255)))
                        elif kind == "solid":
                            put(x, y, bytes((param[0], param[1], param[2], 255)))
                        elif kind == "blend":
                            off = (y * size + x) * 4
                            cur = img[off:off + 3]
                            a = param
                            c = tuple(round(cur[i] * (1 - a)) for i in range(3))
                            img[off:off + 4] = bytes((c[0], c[1], c[2], img[off + 3]))
                        break  # этот пиксель уже закрашен слоем

    raw = b"".join(b"\x00" + bytes(img[y * size * 4:(y + 1) * size * 4])
                   for y in range(size))

    def chunk(typ, data):
        return (struct.pack(">I", len(data)) + typ + data
                + struct.pack(">I", zlib.crc32(typ + data) & 0xffffffff))

    png = b"\x89PNG\r\n\x1a\n"
    png += chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
    png += chunk(b"IDAT", zlib.compress(raw, 9))
    png += chunk(b"IEND", b"")
    with open(path, "wb") as f:
        f.write(png)
    print("wrote %s (%d bytes)" % (path, len(png)))


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    static = os.path.join(here, "static")
    for sz, name in ((180, "icon-180.png"), (192, "icon-192.png"),
                     (512, "icon-512.png")):
        render(sz, os.path.join(static, name))
