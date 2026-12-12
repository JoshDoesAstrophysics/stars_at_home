"""The `starsathome` command line tool."""

from __future__ import annotations

import argparse
import sys

from . import __version__
from .engine import EngineError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="starsathome",
        description="Submit large grids of MESA models to a Stars@Home volunteer network.",
    )
    parser.add_argument("--version", action="version", version=f"starsathome {__version__}")
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    def command(name: str, help_text: str) -> argparse.ArgumentParser:
        return sub.add_parser(name, help=help_text, description=help_text)

    p = command("join", "join a network with the join code someone in it gave you")
    p.add_argument("code", nargs="?", help="the join code (sahnet_...) [STARSATHOME_JOIN]")
    p = command("account", "show your account, or create, import or export its credential")
    p.add_argument("action", nargs="?", default="show", choices=["show", "create", "import", "export"])
    p.add_argument("value", nargs="?", help="for import: the credential (sah_...); for show: an account id")
    command("whoami", "show your account's id, devices and contribution ratio")

    p = command("controls", "list the MESA controls a batch may set")
    p.add_argument("pattern", nargs="?", help="part of a name, or a glob such as 'overshoot_*'")
    p.add_argument("--namelist", choices=["star_job", "eos", "kap", "controls"])
    p.add_argument("--all", action="store_true", help="also show controls that are not allowed")
    p = command("preview", "check a batch file and show what it would run")
    p.add_argument("spec", help="batch file (TOML)")
    p.add_argument("--show-inlist", type=int, metavar="N", help="print the inlist of model N")
    p = command("submit", "submit a batch of models")
    p.add_argument("spec", help="batch file (TOML)")
    p.add_argument("--yes", "-y", action="store_true", help="do not ask for confirmation")
    p = command("status", "show your batches, or one batch")
    p.add_argument("batch", nargs="?", help="batch id (the first characters are enough)")
    p.add_argument("--all", action="store_true", help="show everyone's batches")
    p.add_argument("--wait", action="store_true", help="keep printing until the batch is done")
    p.add_argument("--interval", type=float, default=30.0, help="seconds between updates")
    p = command("tasks", "list the models of a batch")
    p.add_argument("batch")
    p.add_argument("--state", help="only models in this state")
    p = command("fetch", "download and unpack the results of a batch")
    p.add_argument("batch")
    p.add_argument("--out", "-o", help="output directory (default: starsathome-BATCH)")
    p.add_argument("--keep-archives", action="store_true", help="keep the downloaded .tar.gz files too")
    p.add_argument("--keep", action="store_true",
                   help="leave the results on the network after collecting all of them")
    p = command("cancel", "cancel the unfinished models of a batch")
    p.add_argument("batch")
    p = command("release", "tell the network it may delete a batch's results")
    p.add_argument("batch")
    command("queue", "show the network's queue, nodes and contributors")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from . import commands

    handler = getattr(commands, "cmd_" + args.command)
    try:
        return handler(args)
    except (commands.CliError, EngineError) as exc:
        print(f"starsathome: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
