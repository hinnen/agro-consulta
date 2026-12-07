#!/usr/bin/env python3
"""Prova conjunta LINK-CURTO Centro + Vila (pacote pronto para envio)."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _load_main(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"não carregou {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.main


def main() -> int:
    scripts = [
        ROOT / "scripts" / "verify_link_curto_centro_path.py",
        ROOT / "scripts" / "verify_link_curto_vila_path.py",
    ]
    rc = 0
    for script in scripts:
        print(f"=== {script.name} ===")
        code = int(_load_main(script)() or 0)
        if code:
            rc = code
    if rc:
        print("VERIFY_FAIL_PACOTE")
        return rc
    print("VERIFY_OK_PACOTE Centro+Vila")
    return 0


if __name__ == "__main__":
    sys.exit(main())
