"""The `starsathome` commands."""

from __future__ import annotations

import csv
import fnmatch
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from . import engine
from .archive import ArchiveError, extract_archive
from .spec import Catalog, SpecError, load_spec, n_models, summarise

MAX_EXTRACTED_BYTES = 50 * 1024**3
STATES = ("queued", "running", "done", "timed_out", "failed", "cancelled")
# Files every segment of a model writes afresh; kept apart per segment.
PER_SEGMENT = ("inlist", "star.log", "task.json")


class CliError(Exception):
    """A problem to report to the user without a traceback."""


def duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"


def size(n: float | None) -> str:
    if n is None:
        return "-"
    for unit in ("B", "KiB", "MiB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GiB"


# ---------------------------------------------------------------- identity

def _print_account(account: dict[str, Any]) -> None:
    ratio = account["ratio"]
    print(f"account: {account['id']}")
    for device in account["devices"]:
        kind = "node" if device["role"] == "node" else "requester tool"
        print(f"  device {device['id'][:12]}  {kind:<15} {device['name']}")
    print(f"contributed: {account['contributed_core_hours']:.2f} core-hours "
          f"({account['runs_done']} runs)")
    print(f"received:    {account['consumed_core_hours']:.2f} core-hours "
          f"({account['runs_received']} runs)")
    shown = "-" if ratio is None else f"{ratio:.2f}"
    print(f"ratio:       {shown} (contributed / received)")


def cmd_account(args: Any) -> int:
    if args.action == "create":
        made = engine.call("account-create")
        print(f"Created an account on this machine: {made['id']}")
        print("Its credential is the account. `starsathome account export` prints it, so you can "
              "use the same account on another machine or give it to your own nodes.")
    elif args.action == "import":
        if not args.value:
            raise CliError("give the credential to import (it starts with sah_)")
        made = engine.call("account-import", args.value)
        print(f"This machine now uses account {made['id']}")
    elif args.action == "export":
        print(engine.call("account-export")["credential"])
    else:
        _print_account(engine.call("account", *([args.value] if args.value else [])))
    return 0


def cmd_whoami(args: Any) -> int:
    _print_account(engine.call("account"))
    return 0


def cmd_join(args: Any) -> int:
    code = args.code or os.environ.get("STARSATHOME_JOIN") or input("Join code: ")
    joined = engine.call("join", code.strip(), progress=True)
    if joined["created_account"]:
        print("Created an account for you on this machine "
              "(`starsathome account export` prints its credential).")
    print(f"Joined network {joined['name']!r} ({joined['network'][:16]}), which runs MESA "
          f"{joined['mesa_version']} and takes batches of at least {joined['min_grid_size']} models.")
    print(f"Your account: {joined['account']}")
    return 0


# ----------------------------------------------------------------- batches

def get_catalog() -> Catalog:
    return Catalog(engine.call("catalog"))


def cmd_controls(args: Any) -> int:
    catalog = get_catalog()
    pattern = (args.pattern or "*").lower()
    if not any(ch in pattern for ch in "*?["):
        pattern = f"*{pattern}*"
    shown = 0
    for namelist, table in catalog.lists.items():
        if args.namelist and namelist != args.namelist:
            continue
        for name, value in sorted(table.items()):
            if not fnmatch.fnmatch(name, pattern):
                continue
            kind, denied = (value, None) if isinstance(value, str) else value
            if denied and not args.all:
                continue
            kind_name = {"l": "logical", "n": "number", "s": "string"}[kind]
            note = f"NOT ALLOWED: {denied}" if denied else ""
            print(f"{namelist + '.' + name:<52} {kind_name:<8} {note}".rstrip())
            shown += 1
    print(f"{shown} controls (MESA {catalog.mesa}). Their meaning is in MESA's documentation.",
          file=sys.stderr)
    return 0


def _load(args: Any) -> dict[str, Any]:
    try:
        return load_spec(Path(args.spec), get_catalog())
    except SpecError as exc:
        raise CliError(str(exc)) from exc


def _warnings(spec: dict[str, Any]) -> list[str]:
    """Things a requester should know about before spending volunteers' time."""
    notes = []

    def is_set(name: str) -> bool:
        tokens = [spec["base"].get("controls", {}).get(name)]
        tokens += [v for axis in spec["axes"] for var in axis if var["name"] == name for v in var["values"]]
        return any(t and float(t.lower().replace("d", "e")) != 0 for t in tokens)

    if spec["replication"] > 1 and (is_set("d_st_factor") or is_set("am_nu_st_factor")):
        notes.append("Spruit-Tayler mixing (D_ST_factor, am_nu_ST_factor) is not bit-reproducible in MESA "
                     "when run on several threads, so two volunteers will not agree on these models and "
                     "they will end as failed. Use replication = 1 for this batch.")
    if spec.get("start") and spec["start"]["kind"] == "photo":
        notes.append("Starting from a photo is a MESA restart: star_job actions named ..._initial_... are "
                     "skipped. The photo must come from the same MESA release as the network runs.")
    return notes


def cmd_preview(args: Any) -> int:
    spec = _load(args)
    print(summarise(spec))
    for note in _warnings(spec):
        print(f"Note: {note}")
    if args.show_inlist is not None:
        reply = engine.call("render", str(args.show_inlist), send=spec)
        print(f"\n--- inlist for model {args.show_inlist}, exactly as a worker writes it ---")
        print(reply["inlist"], end="")
    else:
        engine.call("check", send=spec)
        print("The network would accept this batch.")
    return 0


def cmd_submit(args: Any) -> int:
    spec = _load(args)
    print(summarise(spec))
    for note in _warnings(spec):
        print(f"Note: {note}")
    n = engine.call("check", send=spec)["n_tasks"]
    copies = f" x {spec['replication']} (each model is run by {spec['replication']} volunteers)" \
        if spec["replication"] > 1 else ""
    hours = n * spec["replication"] * spec["max_wall_s"] / 3600
    unit = "segment" if spec["checkpoint_every"] else "model"
    limit = f"Each {unit} may use up to {spec['max_wall_s'] // 60} minutes of a volunteer's machine{copies}"
    if spec["checkpoint_every"]:
        print(f"{limit}; a model runs for as many segments as it needs.")
    else:
        print(f"{limit}: at most {hours:.0f} machine-hours.")
    if not args.yes:
        if not sys.stdin.isatty():
            raise CliError("refusing to submit without confirmation; pass --yes")
        if input("Submit this batch to volunteer machines? [y/N] ").strip().lower() != "y":
            print("Not submitted.")
            return 1
    made = engine.call("submit", send=spec, progress=True)
    print(f"Submitted batch {made['id'][:10]} with {n_models(spec)} models.")
    if made.get("start_copies") is not None:
        print(f"The starting file was handed to {made['start_copies']} node(s).")
    return 0


def _print_batches(batches: list[dict[str, Any]]) -> None:
    print(f"{'BATCH':<10}  {'NAME':<22} {'STATE':<10} {'MODELS':>7} {'QUEUED':>7} {'RUNNING':>7} "
          f"{'DONE':>6} {'FAILED':>6} {'TIMEOUT':>7}")
    for b in batches:
        c = b["counts"]
        print(f"{b['id'][:10]:<10}  {b['name'][:22]:<22} {b['state']:<10} {b['n_tasks']:>7} "
              f"{c['queued']:>7} {c['running']:>7} {c['done']:>6} {c['failed']:>6} "
              f"{c['timed_out']:>7}")


def cmd_status(args: Any) -> int:
    if args.batch is None:
        batches = engine.call("batches", *(["--all"] if args.all else []))
        if batches:
            _print_batches(batches)
        else:
            print("No batches yet.")
        return 0
    while True:
        batch = engine.call("batch", args.batch)
        _print_batches([batch])
        if not args.wait or batch["state"] != "active":
            return 0
        time.sleep(args.interval)


def cmd_tasks(args: Any) -> int:
    if args.state and args.state not in STATES:
        raise CliError(f"--state must be one of: {', '.join(STATES)}")
    tasks = engine.call("tasks", args.batch, *(["--state", args.state] if args.state else []))
    varied = list(tasks[0]["set"]) if tasks else []
    heads = [v.split(".", 1)[1] for v in varied]
    widths = [max([len(h)] + [len(t["set"][v]) for t in tasks]) for h, v in zip(heads, varied, strict=True)]
    print(f"{'IDX':>6}  {'STATE':<10} {'SEG':>4} {'TRIES':>5} {'WALL':>8} {'RESULT':>10}  "
          + "  ".join(f"{h:<{w}}" for h, w in zip(heads, widths, strict=True)) + "  WHY")
    for t in tasks:
        values = "  ".join(f"{t['set'][v]:<{w}}" for v, w in zip(varied, widths, strict=True))
        why = t.get("code") or t.get("detail") or ""
        wall = t["wall_s"] if t["archives"] else None
        print(f"{t['idx']:>6}  {t['state']:<10} {t['seg']:>4} {t['attempts']:>5} {duration(wall):>8} "
              f"{size(t['size'] if t['archives'] else None):>10}  {values}  {why}")
    return 0


def cmd_cancel(args: Any) -> int:
    batch = engine.call("batch", args.batch)
    engine.call("publish", send={"t": "batch.cancel", "batch": batch["id"]})
    unfinished = batch["counts"]["queued"] + batch["counts"]["running"]
    print(f"Cancelled batch {batch['id'][:10]}: {unfinished} unfinished models will not run.")
    return 0


def cmd_release(args: Any) -> int:
    batch = engine.call("batch", args.batch)
    engine.call("publish", send={"t": "batch.release", "batch": batch["id"]})
    print(f"Released batch {batch['id'][:10]}: the network may now delete its results.")
    return 0


def cmd_queue(args: Any) -> int:
    status = engine.call("status")
    print(f"Network {status['network']!r}: {status['nodes_recently_active']} nodes active recently "
          f"({status['threads_recently_active']} threads), {status['nodes_known']} known")
    store = status["storage"]
    print(f"Storage offered by nodes seen just now: {size(store['capacity'])}, "
          f"{size(store['capacity'] - store['free'])} in use, on {store['nodes']} node(s)")
    for state, n in status["tasks"].items():
        print(f"  {state:<10} {n}")
    if status["leaderboard"]:
        print("Contributors (core-hours given / used):")
        for entry in status["leaderboard"][:20]:
            name = entry["name"] or entry["id"][:12]
            print(f"  {name:<24} {entry['contributed_core_hours']:>10.2f} "
                  f"{entry['consumed_core_hours']:>10.2f}   {entry['runs_done']} runs")
    return 0


# ------------------------------------------------------------------ results

def _unpacked(model_dir: Path) -> int:
    """How many segments of this model are already unpacked."""
    try:
        return int((model_dir / ".segments").read_text())
    except (OSError, ValueError):
        return 0


def _merge(source: Path, dest: Path) -> None:
    """Lay one segment's files over what earlier segments left."""
    for path in sorted(source.rglob("*")):
        target = dest / path.relative_to(source)
        if path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(path, target)


def _unpack_segment(archive: Path, model_dir: Path, seg: int, segmented: bool) -> None:
    with tempfile.TemporaryDirectory(dir=model_dir.parent, prefix=".unpack-") as scratch:
        staging = Path(scratch) / "segment"
        extract_archive(archive, staging, MAX_EXTRACTED_BYTES)
        if segmented:
            # A model run in segments has one log, inlist and summary per
            # segment; its LOGS directory and final model are the union.
            apart = staging / "segments" / f"{seg:04d}"
            for name in PER_SEGMENT:
                if (staging / name).is_file():
                    apart.mkdir(parents=True, exist_ok=True)
                    os.replace(staging / name, apart / name)
        _merge(staging, model_dir)
    (model_dir / ".segments").write_text(f"{seg + 1}\n")


def cmd_fetch(args: Any) -> int:
    """Download and unpack every agreed result that is not already on disk."""
    batch = engine.call("batch", args.batch)
    out = Path(args.out or f"starsathome-{batch['id'][:10]}")
    out.mkdir(parents=True, exist_ok=True)
    segmented = batch["checkpoint_every"] > 0
    have = {str(int(path.name[6:])): _unpacked(path) for path in out.glob("model_[0-9]*") if path.is_dir()}
    reply = engine.call("fetch", batch["id"], "--out", str(out), send={"have": have}, progress=True)
    tasks = reply["tasks"]

    fetched = 0
    for task in tasks:
        model_dir = out / f"model_{task['idx']:06d}"
        for item in task["files"]:
            archive = Path(item["path"])
            try:
                _unpack_segment(archive, model_dir, item["seg"], segmented)
            except ArchiveError as exc:
                raise CliError(f"model {task['idx']}: refusing to unpack: {exc}") from exc
            if not args.keep_archives:
                archive.unlink()
            fetched += 1
    if not args.keep_archives:
        shutil.rmtree(out / ".archives", ignore_errors=True)

    varied = list(tasks[0]["set"]) if tasks else []
    with open(out / "manifest.csv", "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["idx", "directory", "state", "termination_code", "detail", "model_number",
                         "segments", "wall_seconds", "threads", "worker", "verified", *varied])
        for task in tasks:
            got = _unpacked(out / f"model_{task['idx']:06d}")
            writer.writerow([
                task["idx"], f"model_{task['idx']:06d}" if got else "", task["state"],
                task.get("code", ""), task.get("detail", ""), task.get("model", ""), got,
                task["wall_s"] if task["archives"] else "", task.get("threads", ""),
                task.get("worker", ""), task["verified"],
                *(task["set"][v].strip("'") for v in varied),
            ])

    waiting = batch["counts"]["queued"] + batch["counts"]["running"]
    complete = sum(1 for task in tasks if _unpacked(out / f"model_{task['idx']:06d}") == len(task["archives"])
                   and task["archives"])
    print(f"Fetched {fetched} new result archive(s) into {out}/; {complete} of {len(tasks)} models "
          f"have everything computed so far; wrote {out}/manifest.csv.")
    if reply["missing"]:
        print(f"{reply['missing']} archive(s) could not be found on any node reached just now; "
              "run fetch again later.")
    if waiting:
        print(f"{waiting} models are still queued or running; run fetch again later.")
    elif not reply["missing"] and not batch["results_released"]:
        if args.keep:
            print(f"`starsathome release {batch['id'][:10]}` lets the network free the storage.")
        else:
            engine.call("publish", send={"t": "batch.release", "batch": batch["id"]})
            print("You have everything, so the network has been told it may delete its copies.")
    return 0
