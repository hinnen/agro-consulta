"""RT-SN-CAD-FISCAL — defaults e overlay da reforma na aba fiscal do cadastro."""
from __future__ import annotations

from django.test import SimpleTestCase

from produtos.agro_produto_fiscal_defaults import (
    aplicar_fiscal_padrao_em_row_detalhe,
    fiscal_padrao_ui_cadastro,
    merge_fiscal_padrao_cadastro_manual_sp_sn,
)
from produtos.views import _merge_fiscal_overlay_sobre_row_cadastro


class RtSnCadFiscalDefaultsTests(SimpleTestCase):
    def test_padrao_comercio_ui(self):
        p = fiscal_padrao_ui_cadastro()
        self.assertEqual(p["cst_ibs_cbs"], "000")
        self.assertEqual(p["c_class_trib"], "000001")
        self.assertEqual(p["c_ativ_sn"], "01")

    def test_merge_preenche_vazio_sem_apagar(self):
        mf = merge_fiscal_padrao_cadastro_manual_sp_sn({})
        self.assertEqual(mf["cst_ibs_cbs"], "000")
        self.assertEqual(mf["c_class_trib"], "000001")
        self.assertEqual(mf["c_ativ_sn"], "01")

        mf2 = merge_fiscal_padrao_cadastro_manual_sp_sn(
            {"cst_ibs_cbs": "410", "c_class_trib": "410001", "c_ativ_sn": "02"}
        )
        self.assertEqual(mf2["cst_ibs_cbs"], "410")
        self.assertEqual(mf2["c_class_trib"], "410001")
        self.assertEqual(mf2["c_ativ_sn"], "02")

    def test_aplicar_em_row_detalhe(self):
        row = {"ncm": "", "csosn": ""}
        aplicar_fiscal_padrao_em_row_detalhe(row)
        self.assertEqual(row["cst_ibs_cbs"], "000")
        self.assertEqual(row["c_class_trib"], "000001")
        self.assertEqual(row["c_ativ_sn"], "01")

        row2 = {
            "ncm": "23099020",
            "cst_ibs_cbs": "200",
            "c_class_trib": "200001",
            "c_ativ_sn": "04",
        }
        aplicar_fiscal_padrao_em_row_detalhe(row2)
        self.assertEqual(row2["cst_ibs_cbs"], "200")
        self.assertEqual(row2["c_class_trib"], "200001")
        self.assertEqual(row2["c_ativ_sn"], "04")


class RtSnCadFiscalOverlayMergeTests(SimpleTestCase):
    def test_merge_overlay_traz_chaves_reforma(self):
        class _Ov:
            cadastro_extras = {
                "fiscal": {
                    "ncm": "23099020",
                    "cfop": "5102",
                    "csosn": "102",
                    "origem": "0",
                    "cst_pis_cofins": "49",
                    "cst_ibs_cbs": "000",
                    "c_class_trib": "000001",
                    "c_ativ_sn": "01",
                }
            }

        row: dict = {}
        _merge_fiscal_overlay_sobre_row_cadastro(row, _Ov())
        self.assertEqual(row["cst_ibs_cbs"], "000")
        self.assertEqual(row["c_class_trib"], "000001")
        self.assertEqual(row["c_ativ_sn"], "01")
        self.assertEqual(row["ncm"], "23099020")
