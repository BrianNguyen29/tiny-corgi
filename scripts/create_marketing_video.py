#!/usr/bin/env python3
"""Render a short TinyCorgi marketing video from deterministic SVG scenes."""
from __future__ import annotations

import base64
import html
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "assets" / "tinycorgi-marketing.mp4"
CHROME = shutil.which("google-chrome") or shutil.which("chromium")
W, H = 1920, 1080
FPS = 30
DURATIONS = [6.0, 7.0, 8.0, 8.0, 7.0, 8.0]

NAVY = "#172638"
INK = "#253947"
TEAL = "#2da994"
MINT = "#76d9c9"
ORANGE = "#f4a443"
CREAM = "#fff4d9"
PALE = "#f5faf9"
MUTED = "#6e8592"
RED = "#d96459"


def esc(value: str) -> str:
    return html.escape(value, quote=True)


def text(x: int, y: int, value: str, size: int, fill: str = NAVY, weight: int = 600, anchor: str = "start") -> str:
    return f'<text x="{x}" y="{y}" fill="{fill}" font-family="DejaVu Sans,Arial,sans-serif" font-size="{size}px" font-weight="{weight}" text-anchor="{anchor}">{esc(value)}</text>'


def rounded(x: int, y: int, w: int, h: int, fill: str, stroke: str = "none", sw: int = 0, r: int = 24) -> str:
    return f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"/>'


def pill(x: int, y: int, label: str, fill: str = "#e5f6f2", color: str = TEAL, width: int | None = None) -> str:
    width = width or max(120, 24 + len(label) * 15)
    return rounded(x, y, width, 42, fill, "none", 0, 21) + text(x + width // 2, y + 28, label, 18, color, 700, "middle")


def icon_card(x: int, y: int, label: str, command: str, color: str) -> str:
    return (
        rounded(x, y, 430, 190, "white", "#dce8e7", 2, 22)
        + rounded(x + 24, y + 24, 52, 52, color, "none", 0, 16)
        + text(x + 50, y + 59, ">_", 24, "white", 800, "middle")
        + text(x + 96, y + 58, label, 22, NAVY, 700)
        + text(x + 24, y + 112, command, 22, INK, 500)
        + text(x + 24, y + 154, "worker budget: 4", 18, MUTED, 500)
    )


def base(scene: str, kicker: str) -> str:
    dots = ''.join(f'<circle cx="{x}" cy="{y}" r="2" fill="#dce9e6"/>' for x in range(40, W, 48) for y in range(40, H, 48))
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">'
        f'<rect width="{W}" height="{H}" fill="{PALE}"/><g opacity=".55">{dots}</g>'
        f'<path d="M0 870 C400 790 590 950 940 875 S1520 780 1920 850 V1080H0Z" fill="#e9f6f2"/>'
        + pill(84, 72, kicker, "#e5f6f2", TEAL, 220)
        + text(1836, 96, f"0{scene}", 20, MUTED, 700, "end")
    )


def finish() -> str:
    return '</svg>'


def scene_1() -> str:
    s = base("1", "THE PAIN")
    s += text(84, 235, "Your agents are productive.", 70, NAVY, 800)
    s += text(84, 320, "Your workstation is not.", 70, TEAL, 800)
    s += text(88, 390, "Every terminal sees only itself.", 28, MUTED, 500)
    s += icon_card(100, 500, "Codex", "cargo build -j 4", ORANGE)
    s += icon_card(745, 500, "Claude Code", "cargo test -j 4", TEAL)
    s += icon_card(1390, 500, "OpenCode", "npm test -- --run", "#5e83c5")
    for x in (530, 1175, 1820):
        s += f'<path d="M{x} 595H{x + 90}" stroke="#a9c7c0" stroke-width="5" stroke-linecap="round"/><path d="M{x+78} 582l18 13-18 13" fill="none" stroke="#a9c7c0" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/>'
    s += rounded(430, 820, 1060, 74, "#fff0ec", "#f3c2ba", 2, 37)
    s += text(960, 868, "12 workers competing for one memory budget", 28, RED, 700, "middle")
    return s + finish()


def scene_2() -> str:
    s = base("2", "THE FAILURE MODE")
    s += text(84, 225, "Manual worker limits solve one command.", 55, NAVY, 800)
    s += text(84, 295, "They do not coordinate the machine.", 55, TEAL, 800)
    s += text(88, 370, "The result is swapping, OOMs, and one agent waiting behind another.", 25, MUTED, 500)
    s += rounded(125, 480, 1670, 310, "white", "#dce8e7", 2, 28)
    s += text(190, 535, "shared workstation", 21, MUTED, 700)
    s += rounded(190, 600, 1490, 68, "#edf5f4", "none", 0, 34)
    s += rounded(190, 600, 1250, 68, "#f7c1b9", "none", 0, 34)
    s += text(810, 644, "RAM pressure", 22, RED, 800, "middle")
    s += text(1480, 644, "headroom", 20, TEAL, 700, "middle")
    for x, label, color in [(255, "build", ORANGE), (630, "test", TEAL), (1005, "lint", "#5e83c5"), (1380, "agent", RED)]:
        s += rounded(x, 705, 270, 58, color, "none", 0, 16) + text(x + 135, 742, label, 21, "white", 700, "middle")
    s += text(960, 875, "No shared view. No admission policy. No safe fallback.", 28, NAVY, 700, "middle")
    return s + finish()


def scene_3(logo: str) -> str:
    s = base("3", "THE SHIFT")
    s += text(84, 225, "Meet the missing control plane.", 60, NAVY, 800)
    s += text(84, 300, "One memory budget for every build and test.", 42, TEAL, 700)
    s += rounded(690, 390, 540, 330, "white", "#bfe4dc", 3, 40)
    s += f'<image href="data:image/svg+xml;base64,{logo}" x="845" y="420" width="230" height="189"/>'
    s += text(960, 665, "TinyCorgi", 40, NAVY, 800, "middle")
    s += text(960, 760, "admit · shape · protect", 27, MUTED, 600, "middle")
    s += rounded(125, 470, 350, 94, "#fff4d9", "none", 0, 24) + text(300, 528, "workload", 28, NAVY, 700, "middle")
    s += rounded(1450, 470, 350, 94, "#e5f6f2", "none", 0, 24) + text(1625, 528, "safe execution", 28, TEAL, 700, "middle")
    s += '<path d="M475 517H680M1240 517H1450" stroke="#6fcbbb" stroke-width="7" stroke-linecap="round"/><path d="m660 500 24 17-24 17M1430 500l24 17-24 17" fill="none" stroke="#6fcbbb" stroke-width="7" stroke-linecap="round" stroke-linejoin="round"/>'
    s += text(960, 920, "Built for the way coding agents actually work.", 28, NAVY, 600, "middle")
    return s + finish()


def scene_4(logo: str) -> str:
    s = base("4", "HOW IT WORKS")
    s += text(84, 210, "The scheduler makes the tradeoff for you.", 55, NAVY, 800)
    s += text(88, 270, "It learns from history, protects headroom, and keeps shared resources orderly.", 24, MUTED, 500)
    cols = [(120, "01", "Estimate", "past peaks + worker count", ORANGE), (650, "02", "Admit", "fit the shared RAM budget", TEAL), (1180, "03", "Shape", "choose a safe worker count", "#5e83c5"), (1510, "04", "Protect", "locks + process cleanup", "#8c6bc8")]
    for x, n, title, sub, color in cols:
        s += rounded(x, 420, 300, 260, "white", "#dce8e7", 2, 24)
        s += rounded(x + 24, 445, 72, 52, color, "none", 0, 16) + text(x + 60, 480, n, 22, "white", 800, "middle")
        s += text(x + 24, 560, title, 28, NAVY, 800)
        s += text(x + 24, 608, sub, 19, MUTED, 500)
        if x < 1510:
            s += '<path d="M{} 550H{}" stroke="#a9c7c0" stroke-width="4" stroke-linecap="round"/><path d="m{} 538 17 12-17 12" fill="none" stroke="#a9c7c0" stroke-width="4" stroke-linecap="round" stroke-linejoin="round"/>'.format(x+300, x+350, x+334)
    s += rounded(245, 820, 1430, 90, NAVY, "none", 0, 45)
    s += text(960, 875, "Less manual tuning  ·  fewer collisions  ·  more predictable work", 27, "white", 700, "middle")
    return s + finish()


def scene_5(dashboard: str) -> str:
    s = base("5", "THE PAYOFF")
    s += text(84, 190, "Make room for every agent.", 58, NAVY, 800)
    s += text(88, 250, "Keep the workstation responsive while the work keeps moving.", 25, MUTED, 500)
    s += rounded(100, 340, 1020, 500, "white", "#dce8e7", 2, 28)
    s += text(150, 395, "One control surface", 24, NAVY, 800)
    s += f'<image href="data:image/png;base64,{dashboard}" x="150" y="435" width="920" height="448" preserveAspectRatio="xMidYMid slice"/>'
    s += rounded(1210, 365, 580, 112, "#e5f6f2", "none", 0, 24) + text(1250, 415, "Shared memory budget", 28, TEAL, 800)
    s += rounded(1210, 520, 580, 112, "#fff4d9", "none", 0, 24) + text(1250, 570, "Adaptive workers", 28, NAVY, 800)
    s += rounded(1210, 675, 580, 112, "#eef0fb", "none", 0, 24) + text(1250, 725, "Locks + cleanup", 28, "#6752a7", 800)
    s += text(1500, 895, "Your agents get a fair shot at the machine.", 24, NAVY, 700, "middle")
    return s + finish()


def scene_6(logo: str) -> str:
    s = base("6", "TRY THE BETA")
    s += f'<image href="data:image/svg+xml;base64,{logo}" x="820" y="155" width="280" height="230"/>'
    s += text(960, 475, "TinyCorgi", 70, NAVY, 800, "middle")
    s += text(960, 535, "Resource-aware execution for coding agents.", 28, TEAL, 700, "middle")
    s += rounded(430, 635, 1060, 104, NAVY, "none", 0, 18)
    s += text(470, 700, "tinycorgi run -- cargo test -j 2", 29, "#d9fff6", 600)
    s += text(960, 810, "github.com/BrianNguyen29/tiny-corgi", 26, NAVY, 700, "middle")
    s += pill(770, 875, "EXPERIMENTAL BETA", "#fff4d9", "#9b6115", 380)
    return s + finish()


def render_svg(svg: str, path: Path) -> None:
    html_doc = f'''<!doctype html><html><head><meta charset="utf-8"><style>html,body{{margin:0;background:{PALE};overflow:hidden}}</style></head><body>{svg}</body></html>'''
    html_path = path.with_suffix(".html")
    html_path.write_text(html_doc, encoding="utf-8")
    subprocess.run([
        CHROME, "--headless=new", "--disable-gpu", "--no-sandbox",
        f"--window-size={W},{H}", f"--screenshot={path}",
        "--hide-scrollbars", html_path.as_uri(),
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main() -> None:
    if not CHROME:
        raise SystemExit("google-chrome or chromium is required to render scenes")
    logo = base64.b64encode((ROOT / "assets" / "corgi.svg").read_bytes()).decode()
    dashboard = base64.b64encode((ROOT / "assets" / "tinycorgi-top.png").read_bytes()).decode()
    with tempfile.TemporaryDirectory(prefix="tinycorgi-video-") as tmp:
        work = Path(tmp)
        scenes = [scene_1(), scene_2(), scene_3(logo), scene_4(logo), scene_5(dashboard), scene_6(logo)]
        pngs: list[Path] = []
        for index, svg in enumerate(scenes):
            out = work / f"scene-{index:02d}.png"
            render_svg(svg, out)
            pngs.append(out)
        inputs: list[str] = []
        for png, duration in zip(pngs, DURATIONS):
            inputs += ["-loop", "1", "-t", str(duration), "-i", str(png)]
        filter_parts = []
        offset = DURATIONS[0] - 0.6
        last = "[0:v]"
        for idx in range(1, len(pngs)):
            out = f"[v{idx}]"
            filter_parts.append(f"{last}[{idx}:v]xfade=transition=fade:duration=0.6:offset={offset:.3f}{out}")
            last = out
            offset += DURATIONS[idx] - 0.6
        filter_graph = ";".join(filter_parts) + f";{last}format=yuv420p[v]"
        OUT.parent.mkdir(parents=True, exist_ok=True)
        cmd = ["ffmpeg", "-y", *inputs, "-filter_complex", filter_graph, "-map", "[v]", "-r", str(FPS), "-c:v", "libx264", "-preset", "medium", "-crf", "19", "-movflags", "+faststart", "-metadata", "title=TinyCorgi — Resource-aware execution for coding agents", "-metadata", "comment=Experimental beta marketing video", str(OUT)]
        subprocess.run(cmd, check=True)
    print(OUT)


if __name__ == "__main__":
    main()
