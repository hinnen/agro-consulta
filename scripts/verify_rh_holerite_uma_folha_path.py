#!/usr/bin/env python3
"""Path RH-HOLERITE-UMA-FOLHA — duas vias na mesma A4 (estático)."""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []
oks = 0


def ok(msg: str) -> None:
    global oks
    oks += 1
    print("OK", msg)


def fail(msg: str) -> None:
    fails.append(msg)
    print("FAIL", msg)


def read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def main() -> int:
    print("VERIFY RH-HOLERITE-UMA-FOLHA")
    imp = read("rh/templates/rh/fechamento_imprimir.html")
    views = read("rh/views.py")

    if 'class="folha"' in imp and "height: 297mm" in imp:
        ok("folha única A4 297mm")
    else:
        fail("falta wrapper .folha 297mm")

    if "height: 148.5mm" in imp and "min-height: 148.5mm" not in imp:
        ok("cada via fixa em meia folha (sem min-height que estoura)")
    else:
        fail("via ainda usa min-height ou não fixa 148.5mm")

    if "page-break-after: avoid" in imp and "break-after: avoid" in imp:
        ok("CSS impede quebra entre vias")
    else:
        fail("faltam break-after avoid")

    if 'class="corte"' in imp and "position: absolute" in imp and "top: 148.5mm" in imp:
        ok("linha de corte absoluta no meio (não soma altura)")
    else:
        fail("corte ainda ocupa altura entre vias")

    # Não pode haver page-break-after: always / break-before: page forçando 2 folhas
    if "page-break-after: always" in imp or "break-before: page" in imp or "page-break-before: always" in imp:
        fail("CSS força nova página")
    else:
        ok("sem forçar nova página entre vias")

    if "VIA FUNCIONÁRIO" in views and "VIA EMPRESA" in views and imp.count('class="via"') == 1:
        ok("template ainda renderiza as duas vias no loop")
    else:
        # count class="via" in template source is the class definition usage in HTML tag once in loop
        if 'class="via"' in imp and "for via in vias" in imp:
            ok("loop das duas vias intacto")
        else:
            fail("vias quebradas")

    if fails:
        print(f"VERIFY_FAIL {len(fails)}")
        for f in fails:
            print(" -", f)
        return 1
    print(f"VERIFY_OK {oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
