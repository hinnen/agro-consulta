#!/usr/bin/env python3
"""Prova rápida do path RT-SN-IBSCBS (gate + cálculo + XML). Exit 0 = VERIFY_OK."""
from __future__ import annotations

import os
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from importlib import reload
from unittest import mock
from xml.etree import ElementTree as ET


def main() -> int:
    fails = 0
    # 1) off
    with mock.patch.dict(os.environ, {"AGRO_RT_SN_MODO": "off"}, clear=False):
        import produtos.reforma_tributaria_sn_util as m

        reload(m)
        if m.apurar_rt_sn_itens([{"n_item": 1, "v_prod": "100"}]) is not None:
            print("FAIL off ainda calcula")
            fails += 1
        else:
            print("OK off")

    # 2) shadow exemplo 230
    env = {
        "AGRO_RT_SN_MODO": "shadow",
        "AGRO_RT_SN_P_IBS": "0.0068",
        "AGRO_RT_SN_P_CBS": "0.6132",
    }
    with mock.patch.dict(os.environ, env, clear=False):
        import produtos.reforma_tributaria_sn_util as m

        reload(m)
        ap = m.apurar_rt_sn_itens([{"n_item": 1, "v_prod": "230.00"}])
        if not ap or ap.injeta_xml or ap.v_cbs_tot != Decimal("1.41") or ap.v_ibs_tot != Decimal("0.02"):
            print("FAIL shadow 230", ap.para_dict() if ap else None)
            fails += 1
        else:
            print("OK shadow 230")

        # 3) XML force structure
        os.environ["AGRO_RT_SN_MODO"] = "force"
        reload(m)
        ap2 = m.apurar_rt_sn_itens([{"n_item": 1, "v_prod": "230.00"}])
        NS = "http://www.portalfiscal.inf.br/nfe"
        imposto = ET.Element(f"{{{NS}}}imposto")
        m.anexar_ibscbs_item_sn(imposto, ap2.itens[0])
        erros = m.validar_estrutura_item_xml(imposto)
        if erros or "gIBSCBS>" in ET.tostring(imposto, encoding="unicode"):
            print("FAIL xml", erros)
            fails += 1
        else:
            print("OK xml gTribSN")

    # 4) schema pack
    from produtos.nfe_saida_xml_validate_util import xsd_nfe_schema_pack, xsd_nfe_disponivel

    if not xsd_nfe_disponivel() or xsd_nfe_schema_pack() not in ("PL_010h", "PL_010f"):
        print("FAIL schema")
        fails += 1
    else:
        print("OK schema", xsd_nfe_schema_pack())

    if fails:
        print(f"VERIFY_FAIL {fails}")
        return 1
    print("VERIFY_OK 4")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
