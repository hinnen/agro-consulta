#!/usr/bin/env python3
"""Prova do path RT-SN-CAD-FISCAL (aba fiscal cadastro ERP). Exit 0 = VERIFY_OK."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()


def main() -> int:
    fails = 0
    modal = (
        ROOT
        / "produtos"
        / "templates"
        / "produtos"
        / "_modal_editar_produto_cadastro_erp.inc.html"
    )
    txt = modal.read_text(encoding="utf-8")
    for needle in (
        'id="edit-cst-ibs-cbs"',
        'id="edit-c-class-trib"',
        'id="edit-c-ativ-sn"',
        "cst_ibs_cbs: gv('edit-cst-ibs-cbs')",
        "c_class_trib: gv('edit-c-class-trib')",
        "c_ativ_sn: gv('edit-c-ativ-sn')",
        "Código IBS/CBS",
        "Classificação tributária",
        "Atividade Simples",
    ):
        if needle not in txt:
            print("FAIL modal falta", needle)
            fails += 1
    else:
        print("OK modal + payload JS")

    from produtos.agro_produto_fiscal_defaults import (
        fiscal_padrao_ui_cadastro,
        merge_fiscal_padrao_cadastro_manual_sp_sn,
    )

    p = fiscal_padrao_ui_cadastro()
    if (p.get("cst_ibs_cbs"), p.get("c_class_trib"), p.get("c_ativ_sn")) != (
        "000",
        "000001",
        "01",
    ):
        print("FAIL defaults", p)
        fails += 1
    else:
        print("OK defaults comércio")

    mf = merge_fiscal_padrao_cadastro_manual_sp_sn({"cst_ibs_cbs": "410"})
    if mf["cst_ibs_cbs"] != "410" or mf["c_class_trib"] != "000001":
        print("FAIL merge preserva/completa", mf)
        fails += 1
    else:
        print("OK merge não apaga valor")

    views = (ROOT / "produtos" / "views.py").read_text(encoding="utf-8")
    view_needles = (
        '("cst_ibs_cbs", 3)',
        '("c_class_trib", 6)',
        '("c_ativ_sn", 2)',
        '"cst_ibs_cbs": mf.get("cst_ibs_cbs"',
        '("cst_ibs_cbs", "cst_ibs_cbs", 3)',
    )
    view_miss = [n for n in view_needles if n not in views]
    if view_miss:
        for n in view_miss:
            print("FAIL views falta", n)
            fails += 1
    else:
        print("OK save + merge overlay")

    from produtos.nfce_fiscal_produto_util import fiscal_por_produto_id

    fis = fiscal_por_produto_id("produto-inexistente-rt-sn-cad")
    if (fis.get("cst_ibs_cbs"), fis.get("c_class_trib"), fis.get("c_ativ_sn")) != (
        "000",
        "000001",
        "01",
    ):
        print("FAIL motor mapeia defaults", fis)
        fails += 1
    else:
        print("OK motor lê chaves overlay")

    if fails:
        print(f"VERIFY_FAIL {fails}")
        return 1
    print("VERIFY_OK 5")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
