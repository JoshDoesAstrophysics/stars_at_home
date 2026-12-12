"""Batch files: a base inlist plus axes of values.

A batch file is TOML::

    name = "fgk-main-sequence"
    inlist = "inlist_project"        # your ordinary MESA inlist (optional)
    max_wall_minutes = 120

    [set.controls]                   # overrides applied to every model
    mixing_length_alpha = 1.9

    [[axis]]                         # every combination of axes is one model
    controls.initial_mass = { linspace = [0.8, 1.4, 13] }

    [[axis]]                         # controls on one axis vary together
    controls.initial_z = [0.01, 0.02]
    kap.Zbase          = [0.01, 0.02]

Long models can be cut into segments that different volunteers run one after
another (``checkpoint_every = 500`` models), and every model can start from
a file of yours instead of from scratch (``start_model = "wd.mod"`` or
``start_photo = "x00001200"``).

This module turns that into the wire form nodes accept, in which every value
is a Fortran token, and checks it against the network's control catalog so
mistakes are reported before anything is signed.
"""

from __future__ import annotations

import difflib
import math
import re
import tomllib
from pathlib import Path
from typing import Any

from .namelist import NAMELISTS, NUMBER, InlistError, load_inlist

SPEC_KEYS = {"name", "description", "inlist", "max_wall_minutes", "replication", "checkpoint_every",
             "start_model", "start_photo", "set", "axis"}
TEXT = re.compile(r"[A-Za-z0-9_.+\- ]{0,64}")
INDEXED = re.compile(r"([a-z][a-z0-9_]*)(\(\d{1,6}(,\d{1,6})?\))?")
KINDS = {"l": "a logical (true or false)", "n": "a number", "s": "a string"}


class SpecError(ValueError):
    pass


class Catalog:
    """The controls a network allows, as served by its nodes."""

    def __init__(self, doc: dict[str, Any]):
        self.mesa: str = doc["mesa"]
        self.lists: dict[str, dict[str, Any]] = doc["namelists"]

    def entry(self, namelist: str, name: str) -> tuple[str, str | None] | None:
        """(kind, reason it is denied or None) for a control, or None if unknown."""
        match = INDEXED.fullmatch(name)
        value = self.lists.get(namelist, {}).get(match.group(1)) if match else None
        if value is None:
            return None
        return (value, None) if isinstance(value, str) else (value[0], value[1])

    def check(self, namelist: str, name: str, token: str) -> None:
        label = f"{namelist}.{name}"
        if namelist not in NAMELISTS:
            raise SpecError(f"{label}: unknown namelist (use star_job, eos, kap or controls)")
        entry = self.entry(namelist, name)
        if entry is None:
            close = difflib.get_close_matches(name.split("(")[0], self.lists[namelist], n=3)
            hint = f"; did you mean {', '.join(close)}?" if close else ""
            raise SpecError(f"{label}: MESA {self.mesa} has no such control{hint}")
        kind, denied = entry
        if denied:
            raise SpecError(f"{label}: cannot be set ({denied})")
        actual = token_kind(token)
        if actual is None:
            raise SpecError(
                f"{label} = {token}: strings may only contain letters, digits, spaces and "
                "_ . + - (no path separators), at most 64 characters")
        if actual != kind:
            raise SpecError(f"{label} = {token}: expected {KINDS[kind]}")


def token_kind(token: str) -> str | None:
    if token.lower() in (".true.", ".false."):
        return "l"
    if len(token) <= 40 and NUMBER.fullmatch(token):
        return "n"
    if len(token) >= 2 and token[0] == token[-1] == "'":
        inner = token[1:-1]
        if TEXT.fullmatch(inner) and ".." not in inner:
            return "s"
    return None


def fortran_real(x: float) -> str:
    if not math.isfinite(x):
        raise SpecError(f"{x} is not a finite number")
    text = repr(float(x))
    return text.replace("e", "d") if "e" in text else text + "d0"


def to_token(value: Any, kind: str | None, label: str) -> str:
    """Turn a TOML value into a Fortran token, guided by the control's kind."""
    if isinstance(value, bool):
        return ".true." if value else ".false."
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return fortran_real(value)
    if isinstance(value, str):
        # Lets a batch file say "1d-3" for a numeric control.
        if kind == "n" and NUMBER.fullmatch(value.strip()):
            return value.strip()
        return f"'{value}'"
    raise SpecError(f"{label}: values must be true/false, numbers or strings, not {value!r}")


def _generate(label: str, kind: str, args: Any) -> list[float]:
    numbers = isinstance(args, list) and len(args) == 3 and all(
        isinstance(a, (int, float)) and not isinstance(a, bool) for a in args)
    if not numbers:
        raise SpecError(f"{label}: {kind} takes three numbers")
    start, stop, third = (float(a) for a in args)
    if kind in ("linspace", "logspace"):
        if third != int(third) or not 1 <= third <= 1_000_000:
            raise SpecError(
                f"{label}: {kind} = [start, stop, n] needs a whole number n of at least 1")
        n = int(third)
        if kind == "logspace":
            if start <= 0 or stop <= 0:
                raise SpecError(f"{label}: logspace needs positive start and stop")
            start, stop = math.log10(start), math.log10(stop)
        points = [start] if n == 1 else [start + (stop - start) * i / (n - 1) for i in range(n)]
        if kind == "logspace":
            points = [10.0 ** p for p in points]
    elif kind == "arange":
        if third <= 0 or stop < start:
            raise SpecError(
                f"{label}: arange = [start, stop, step] needs step > 0 and stop >= start")
        n = int(math.floor((stop - start) / third + 1e-9)) + 1
        if n > 1_000_000:
            raise SpecError(f"{label}: too many values")
        points = [start + i * third for i in range(n)]
    else:
        raise SpecError(f"{label}: unknown generator {kind!r} (use linspace, logspace or arange)")
    # Trim binary noise so values read as the requester wrote them.
    return [float(f"{p:.12g}") for p in points]


def _axis_values(label: str, raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict) and len(raw) == 1:
        (kind, args), = raw.items()
        return _generate(label, kind, args)
    raise SpecError(
        f"{label}: an axis is a list of values or one of {{linspace = [start, stop, n]}}, "
        "{logspace = [start, stop, n]}, {arange = [start, stop, step]}")


def build_spec(doc: dict[str, Any], base_dir: Path, catalog: Catalog) -> dict[str, Any]:
    """Turn a parsed batch file into the wire form, checking every control."""
    unknown = set(doc) - SPEC_KEYS
    if unknown:
        raise SpecError(f"unknown keys in the batch file: {', '.join(sorted(unknown))}")
    name = doc.get("name")
    if not isinstance(name, str) or not name.strip():
        raise SpecError("the batch file needs a name")
    wall = doc.get("max_wall_minutes", 120)
    replication = doc.get("replication", 1)
    every = doc.get("checkpoint_every", 0)
    for label, value, least in (("max_wall_minutes", wall, 1), ("replication", replication, 1),
                                ("checkpoint_every", every, 0)):
        if isinstance(value, bool) or not isinstance(value, int) or value < least:
            raise SpecError(f"{label} must be a whole number of at least {least}")
    starts = [(kind, doc[key]) for kind, key in (("model", "start_model"), ("photo", "start_photo"))
              if key in doc]
    if len(starts) > 1:
        raise SpecError("give start_model or start_photo, not both")
    start = None
    if starts:
        kind, value = starts[0]
        if not isinstance(value, str):
            raise SpecError(f"start_{kind} must be the path of a file")
        path = base_dir / value
        if not path.is_file() or path.stat().st_size == 0:
            raise SpecError(f"start_{kind}: {path} is not a file with anything in it")
        start = {"kind": kind, "path": str(path)}

    base: dict[str, dict[str, str]] = {namelist: {} for namelist in NAMELISTS}
    if "inlist" in doc:
        if not isinstance(doc["inlist"], str):
            raise SpecError("inlist must be the path of an inlist file")
        try:
            loaded = load_inlist(base_dir / doc["inlist"])
        except InlistError as exc:
            raise SpecError(str(exc)) from exc
        for namelist in NAMELISTS:
            base[namelist].update(loaded[namelist])

    def kind_of(namelist: str, control: str) -> str | None:
        entry = catalog.entry(namelist, control) if namelist in NAMELISTS else None
        return entry[0] if entry else None

    overrides = doc.get("set", {})
    if not isinstance(overrides, dict) or not all(isinstance(v, dict) for v in overrides.values()):
        raise SpecError("[set] holds one table per namelist, for example [set.controls]")
    for namelist, table in overrides.items():
        if namelist not in NAMELISTS:
            raise SpecError(
                f"[set.{namelist}]: unknown namelist (use star_job, eos, kap or controls)")
        for control, value in table.items():
            control = control.lower()
            label = f"{namelist}.{control}"
            base[namelist][control] = to_token(value, kind_of(namelist, control), label)

    axes_doc = doc.get("axis", [])
    if not isinstance(axes_doc, list) or not all(isinstance(a, dict) for a in axes_doc):
        raise SpecError("each [[axis]] is a table of namelist.control = values")
    axes = []
    for number, axis in enumerate(axes_doc):
        variables = []
        # `controls.x = [...]` arrives nested; `"controls.x(1)" = [...]`
        # arrives as one quoted key. Accept both.
        nested: dict[str, Any] = {}
        for key, value in axis.items():
            if "." in key and not isinstance(value, dict):
                namelist, _, control = key.partition(".")
                nested.setdefault(namelist, {})[control] = value
            elif isinstance(value, dict) and isinstance(nested.get(key, {}), dict):
                nested.setdefault(key, {}).update(value)
            else:
                nested[key] = value
        for namelist, table in nested.items():
            if not isinstance(table, dict):
                raise SpecError(
                    f"axis {number}: write controls as namelist.control, e.g. "
                    "controls.initial_mass")
            for control, raw in table.items():
                control = control.lower()
                label = f"{namelist}.{control}"
                values = _axis_values(label, raw)
                tokens = [to_token(v, kind_of(namelist, control), label) for v in values]
                variables.append({"ns": namelist, "name": control, "values": tokens})
        if not variables:
            raise SpecError(f"axis {number} sets no controls")
        lengths = {len(v["values"]) for v in variables}
        if len(lengths) != 1:
            detail = ", ".join(f"{v['ns']}.{v['name']} has {len(v['values'])}" for v in variables)
            raise SpecError(
                f"axis {number}: controls on one axis vary together and need equally many "
                f"values ({detail})")
        axes.append(variables)

    # Check everything locally so mistakes come back with helpful messages.
    for namelist, table in base.items():
        for control, token in table.items():
            catalog.check(namelist, control, token)
    for variables in axes:
        for variable in variables:
            for token in variable["values"]:
                catalog.check(variable["ns"], variable["name"], token)
    return {
        "name": name.strip(),
        "description": str(doc.get("description", "")),
        "mesa": catalog.mesa,
        "max_wall_s": wall * 60,
        "replication": replication,
        "checkpoint_every": every,
        "base": {namelist: table for namelist, table in base.items() if table},
        "axes": axes,
        # Not part of the wire form: the tool uploads the file and replaces
        # this with a description of the uploaded pieces.
        "start": start,
    }


def load_spec(path: Path, catalog: Catalog) -> dict[str, Any]:
    try:
        with open(path, "rb") as fh:
            doc = tomllib.load(fh)
    except OSError as exc:
        raise SpecError(f"cannot read {path}: {exc}") from exc
    except tomllib.TOMLDecodeError as exc:
        raise SpecError(f"{path} is not valid TOML: {exc}") from exc
    return build_spec(doc, Path(path).parent, catalog)


def n_models(spec: dict[str, Any]) -> int:
    return math.prod(len(axis[0]["values"]) for axis in spec["axes"])


def summarise(spec: dict[str, Any]) -> str:
    lines = [f"Batch {spec['name']!r}: {n_models(spec)} models"]
    for number, axis in enumerate(spec["axes"]):
        count = len(axis[0]["values"])
        names = " + ".join(f"{v['ns']}.{v['name']}" for v in axis)
        shown = ", ".join(axis[0]["values"][:6]) + (", ..." if count > 6 else "")
        lines.append(f"  axis {number}: {names}: {count} values ({shown})")
    fixed = sum(len(table) for table in spec["base"].values())
    lines.append(f"  {fixed} controls are the same for every model")
    if spec.get("start"):
        what = {"model": "the saved model", "photo": "the photo"}[spec["start"]["kind"]]
        lines.append(f"  every model starts from {what} {spec['start']['path']}")
    if spec.get("checkpoint_every"):
        lines.append(f"  models are handed on between volunteers every {spec['checkpoint_every']} steps")
    return "\n".join(lines)
