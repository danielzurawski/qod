"""The hidden `qod --.- --- -..` signal.

QOD is the maritime Q code "Can you communicate with me in ...?", followed by a digit
that names the language (QOD2 is French). Here the digits are the doors a QoD station
speaks: 0 MCP, 1 Flight SQL, 2 Quack, 3 REST data, 4 Console. The station answers with
the doors that are open, or, when nobody answers, with Q-code static.

The numbering is frozen. QRK 1 (readability 1, "unreadable") and QRT ("stop sending") are
the two Q codes of the static, which reads as the station not being heard at all.

Typer would reject `--.-` as an unknown option, so `main()` offers argv to `parse_signal`
first. Read-only, and it never prints a credential.
"""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TextIO

from .config import Settings, default_profile, load_settings
from .morse_doors import Door, listen
from .morse_snippets import MARITIME_LANGUAGES, connection_blocks, values_for

MORSE_QOD: tuple[str, str, str] = ("--.-", "---", "-..")

_DIGITS = "0123456789"
_LAST_DOOR = 4
_REST_DATA = 3

# 12 frames of 0.15 s: the animation never takes more than 2.0 s in total.
_WAVE_FRAMES = 12
_WAVE_FRAME_S = 0.15
_WAVE = "~-=^"

_DUCK = (
    r"    __",
    r"___( o)>",
    r"\ <_. )",
    r" `---'",
)


@dataclass(frozen=True)
class Signal:
    profile: str | None
    door: str | None


def parse_signal(argv: list[str]) -> Signal | None:
    """`[--profile X | --profile=X] --.- --- -.. [ONE_ARG]` and nothing else, else None."""
    args = list(argv)
    profile: str | None = None
    if args[:1] == ["--profile"] and len(args) >= 2:
        profile, args = args[1], args[2:]
    elif args and args[0].startswith("--profile="):
        profile, args = args[0].split("=", 1)[1], args[1:]
    if tuple(args[:3]) != MORSE_QOD or len(args) > 4:
        return None
    return Signal(profile, args[3] if len(args) == 4 else None)


def _isatty(out: TextIO) -> bool:
    isatty = getattr(out, "isatty", None)
    return bool(isatty and isatty())


def _can_encode(out: TextIO, text: str) -> bool:
    # A stream with no encoding (an in-memory buffer) is taken to be capable.
    try:
        text.encode(getattr(out, "encoding", None) or "utf-8")
    except (UnicodeEncodeError, LookupError):
        return False
    return True


def _static(out: TextIO, sleep: Callable[[float], None]) -> int:
    # Nobody answers: we reply in Q code, ASCII only so that every Windows console can print it.
    # QRK 1 is readability 1, "unreadable" (the QRK scale of the 1912 table), and QRT is
    # "stop sending" (colloquially, shut off the radio). Likely causes: nothing listens at
    # manager_url, the URL is wrong, or what answers is not QoD. Check `qod config`,
    # `qod status` and `qod login`.
    if _isatty(out):
        try:
            for i in range(_WAVE_FRAMES):
                out.write("\r" + "".join(_WAVE[(i + j) % len(_WAVE)] for j in range(24)))
                out.flush()
                sleep(_WAVE_FRAME_S)
        except KeyboardInterrupt:
            out.write("\r" + " " * 24 + "\r")
            return 130
        out.write("\r" + " " * 24 + "\r")
    out.write("QOD? QOD? QOD?\nQRK 1. QRT.\n")
    return 1


def _door_row(door: Door, marks: tuple[str, str]) -> str:
    mark = marks[0] if door.open else marks[1]
    if door.open:
        where = door.address
    elif door.off:
        where = "off (QOD_DATA_EDGE_ENABLED)" if door.number == _REST_DATA else "off"
    else:
        where = "no answer"
    return f"QOD{door.number}  {door.name:<11}{mark}  {where}"


def _detail(door: Door, settings: Settings, out: TextIO) -> None:
    if door.off:
        extra = " It opens with QOD_DATA_EDGE_ENABLED=true." if door.number == _REST_DATA else ""
        out.write(f"QOD{door.number} {door.name}: off on this station.{extra}\n")
        return
    if not door.open:
        out.write(f"QOD{door.number} {door.name}: no answer from {door.address}.\n")
        return
    out.write(f"QOD{door.number}  {door.name}  {door.address}\n")
    for title, code in connection_blocks(door, values_for(settings)):
        out.write(f"\n{title}\n")
        for line in code.splitlines():
            out.write(f"    {line}\n")


def run(
    signal: Signal,
    out: TextIO | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    out = out if out is not None else sys.stdout
    number: int | None = None
    if signal.door is not None:
        if len(signal.door) != 1 or signal.door not in _DIGITS:
            out.write("QOD? Only 0 to 9 on this frequency.\n")
            return 2
        number = int(signal.door)
        if number > _LAST_DOOR:
            out.write(
                f"QOD{number}? {MARITIME_LANGUAGES[number]}? "
                "This station speaks QOD0 to QOD4 only.\n"
            )
            return 0

    profile = signal.profile or os.environ.get("QOD_PROFILE") or default_profile()
    settings = load_settings(profile)
    try:
        station = listen(settings.manager_url)
    except KeyboardInterrupt:
        return 130
    if station is None:
        return _static(out, sleep)

    if number is not None:
        _detail(station.doors[number], settings, out)
        return 0

    if _isatty(out):
        out.write("\n".join(_DUCK) + "\n")
    out.write(f"QOD? signal received from {station.manager_url}. Ready to quack.\n")
    marks = ("✓", "✗") if _can_encode(out, "✓✗") else ("+", "x")
    for door in station.doors:
        out.write(_door_row(door, marks) + "\n")
    return 0
