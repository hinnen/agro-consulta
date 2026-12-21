# -*- coding: utf-8 -*-
"""Prova — fundo e moldura da marca por folha (DSP-FUNDO-MOLDURA-FOLHA)."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []
oks: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        oks.append(name)
        print(f"  OK  {name}" + (f" — {detail}" if detail else ""))
    else:
        fails.append(name)
        print(f"  FAIL {name}" + (f" — {detail}" if detail else ""))


def main() -> int:
    html = (ROOT / "produtos/templates/produtos/dispenser_a6_studio.html").read_text(
        encoding="utf-8"
    )
    print("== Fundo/moldura por folha ==")
    check("nao_grava_chrome", "localStorage.setItem(BRAND_BG_KEY" not in html)
    check("apaga_chave_velha", "localStorage.removeItem(BRAND_BG_KEY)" in html)
    check("apaga_borda_velha", "localStorage.removeItem(BRAND_BORDER_KEY)" in html)
    check("aplica_fundo_sempre", "setBrandBg(sheet.brandBg);" in html)
    check("aplica_borda_sempre", "setBrandBorder(sheet.brandBorder);" in html)
    check("nao_so_se_vier", "if (sheet.brandBg != null) setBrandBg(sheet.brandBg);" not in html)
    check("snapshot_fundo", "brandBg: brandBg || \"\"," in html)
    check("lean_fundo", "brandBg: sheet.brandBg != null ? sheet.brandBg : \"\"," in html)
    check("restaura_ao_abrir", "function restoreActiveFolhaChrome" in html)
    check("puxa_nuvem_restaura", "restoreActiveFolhaChrome();" in html)
    check("pinta_so_folha_aberta", "function patchActiveFolhaBrand" in html)
    print(f"\n{len(oks)}/{len(oks) + len(fails)}")
    if fails:
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
