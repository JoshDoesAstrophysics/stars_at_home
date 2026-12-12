"""The link between this tool and the network.

Everything that touches the network (keys, signatures, the ledger, peer
connections, transfers) is done by `starsathome-node`, the same program
volunteers run, started here as a short-lived helper. This module finds it,
runs one operation, and returns what it printed as JSON.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any


class EngineError(Exception):
    """The helper reported a problem; the message is meant for the user."""


def config_dir() -> Path:
    if os.environ.get("STARSATHOME_CONFIG_DIR"):
        return Path(os.environ["STARSATHOME_CONFIG_DIR"])
    base = os.environ.get("XDG_CONFIG_HOME") or os.path.join(os.path.expanduser("~"), ".config")
    return Path(base) / "starsathome"


def find_engine() -> str:
    """Path of the `starsathome-node` program."""
    explicit = os.environ.get("STARSATHOME_NODE")
    if explicit:
        if not os.access(explicit, os.X_OK):
            raise EngineError(f"STARSATHOME_NODE={explicit} is not an executable file")
        return explicit
    beside = Path(sys.executable).parent / "starsathome-node"
    for candidate in (str(beside), shutil.which("starsathome-node")):
        if candidate and os.access(candidate, os.X_OK):
            return candidate
    raise EngineError(
        "cannot find the starsathome-node program. It is installed with this tool when you "
        "`pip install` it with a Rust toolchain present; otherwise copy it out of the container "
        "image (see docs/QUICKSTART.md) and put it on your PATH or name it in STARSATHOME_NODE."
    )


def call(*args: str, send: Any = None, progress: bool = False) -> Any:
    """Run one operation and return its JSON result."""
    command = [find_engine(), "tool", "--dir", str(config_dir()), *args]
    try:
        done = subprocess.run(
            command,
            input=None if send is None else json.dumps(send),
            stdout=subprocess.PIPE,
            # Progress lines go straight to the user's terminal.
            stderr=None if progress else subprocess.PIPE,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise EngineError(f"cannot run {command[0]}: {exc}") from exc
    if done.returncode != 0:
        message = (done.stderr or "").strip().removeprefix("Error: ").removeprefix("error: ")
        raise EngineError(message or f"{command[0]} failed with status {done.returncode}")
    try:
        return json.loads(done.stdout)
    except ValueError as exc:
        raise EngineError(f"unexpected output from {command[0]}: {done.stdout[:200]!r}") from exc
