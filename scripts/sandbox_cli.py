#!/usr/bin/env python3
"""Executable wrapper for the turnkey Airport Ops Lakehouse Sandbox CLI."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path


def _run() -> int:
    repo_root = Path(__file__).resolve().parents[1]
    if str(repo_root) not in sys.path:
        sys.path.insert(0, str(repo_root))
    cli_mod = importlib.import_module("airport_ops_demo.sandbox.cli")
    return int(cli_mod.main())


if __name__ == "__main__":
    raise SystemExit(_run())
