"""Minimal Crukx CLI."""

from __future__ import annotations

import argparse

from . import Crukx


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="crukx", description="Crukx durable workflows")
    parser.add_argument("db", nargs="?", default=":memory:", help="SQLite state file")
    args = parser.parse_args(argv)
    c = Crukx({"dbPath": args.db})
    print(f"crukx ready ({args.db})")
    c.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
