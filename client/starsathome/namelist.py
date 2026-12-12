"""Read MESA inlists.

Requesters describe a batch with the inlist they already have. This module
reads it the way MESA does, following `read_extra_*_inlist` chains, and
returns one flat set of `name = value` assignments per namelist. Values stay
as Fortran text, so `1d-3` is submitted exactly as written.
"""

from __future__ import annotations

import re
from pathlib import Path

NAMELISTS = ("star_job", "eos", "kap", "controls")
MAX_DEPTH = 5

NUMBER = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([dDeE][+-]?\d+)?")
NAME = re.compile(r"([A-Za-z][A-Za-z0-9_]*)\s*(\(\s*\d+\s*(,\s*\d+\s*)?\))?")
EXTRA = re.compile(r"(read_extra_(\w+)_inlist|extra_(\w+)_inlist_name)(\((\d+)\))?")

Assignments = dict[str, dict[str, str]]


class InlistError(ValueError):
    pass


def strip_comment(line: str) -> str:
    quote = None
    for i, ch in enumerate(line):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "!":
            return line[:i]
    return line


def to_token(value: str, where: str) -> str:
    """Normalise one Fortran value to the form nodes accept."""
    value = value.strip().rstrip(",").strip()
    lower = value.lower()
    if lower in (".true.", ".false."):
        return lower
    if lower in (".t.", "t", "true"):
        return ".true."
    if lower in (".f.", "f", "false"):
        return ".false."
    number = lower[:-3] if lower.endswith("_dp") else value
    if NUMBER.fullmatch(number):
        return number
    if len(value) >= 2 and value[0] in "'\"" and value[-1] == value[0]:
        inner = value[1:-1]
        if "'" in inner or '"' in inner:
            raise InlistError(f"{where}: strings containing quotes are not supported")
        return f"'{inner}'"
    if "," in value or "*" in value:
        raise InlistError(
            f"{where}: write one value per line (lists like 'a = 1, 2' and repeats like "
            "'3*0' are not supported)")
    raise InlistError(f"{where}: cannot understand the value {value!r}")


def parse_inlist(text: str, origin: str = "inlist") -> Assignments:
    """Parse inlist text into {namelist: {name: token}}. Names are lower-cased."""
    found: Assignments = {}
    current: str | None = None
    for number, raw in enumerate(text.splitlines(), 1):
        line = strip_comment(raw).strip()
        where = f"{origin}:{number}"
        if not line:
            continue
        if line.startswith("&"):
            if current is not None:
                raise InlistError(f"{where}: &{current} is not closed with /")
            current = line[1:].strip().lower()
            found.setdefault(current, {})
            continue
        if line.startswith("/"):
            if current is None:
                raise InlistError(f"{where}: '/' without a namelist")
            current = None
            continue
        if current is None:
            raise InlistError(f"{where}: text outside a namelist: {line!r}")
        left, eq, right = line.partition("=")
        match = NAME.fullmatch(left.strip())
        if not eq or not match:
            raise InlistError(f"{where}: expected 'name = value', got {line!r}")
        name = re.sub(r"\s+", "", left.strip()).lower()
        found[current][name] = to_token(right, where)
    if current is not None:
        raise InlistError(f"{origin}: &{current} is not closed with /")
    return found


def _resolve(path: Path, namelist: str, depth: int, seen: tuple[Path, ...]) -> dict[str, str]:
    """Assignments for one namelist from `path` and the inlists it pulls in."""
    if depth > MAX_DEPTH:
        raise InlistError(f"{path}: inlists are nested more than {MAX_DEPTH} deep")
    if path in seen:
        raise InlistError(f"{path}: inlists include each other in a loop")
    try:
        text = path.read_text()
    except OSError as exc:
        raise InlistError(f"cannot read inlist {path}: {exc}") from exc
    own = parse_inlist(text, str(path)).get(namelist, {})
    result: dict[str, str] = {}
    flags: dict[int, bool] = {}
    names: dict[int, str] = {}
    for name, token in own.items():
        extra = EXTRA.fullmatch(name)
        if not extra:
            result[name] = token
        elif (extra.group(2) or extra.group(3)) != namelist:
            raise InlistError(f"{path}: {name} does not belong in &{namelist}")
        elif extra.group(2):
            flags[int(extra.group(5) or 1)] = token == ".true."
        else:
            names[int(extra.group(5) or 1)] = token.strip("'")
    # MESA reads the extra inlists after the file that names them, in order,
    # so their values replace the ones set here.
    for index in sorted(flags):
        if flags[index]:
            if not names.get(index):
                raise InlistError(
                    f"{path}: read_extra_{namelist}_inlist({index}) is set without a file name")
            result.update(_resolve(path.parent / names[index], namelist, depth + 1, (*seen, path)))
    return result


def load_inlist(path: Path) -> Assignments:
    """Read an inlist as MESA would, flattened into one set of assignments."""
    path = Path(path)
    return {namelist: _resolve(path, namelist, 1, ()) for namelist in NAMELISTS}
