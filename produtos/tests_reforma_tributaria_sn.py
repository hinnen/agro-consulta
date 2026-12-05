"""Provas do motor Reforma Tributária SN (IBS/CBS) — gate + cálculo + XML."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from unittest import mock
from xml.etree import ElementTree as ET

from django.test import SimpleTestCase


NS = "http://www.portalfiscal.inf.br/nfe"


class ReformaTributariaSnGateTests(SimpleTestCase):
    def test_modo_off_nao_calcula(self):
        with mock.patch.dict("os.environ", {"AGRO_RT_SN_MODO": "off"}, clear=False):
            from produtos.reforma_tributaria_sn_util import apurar_rt_sn_itens

            ap = apurar_rt_sn_itens(
                [{"n_item": 1, "v_prod": "100.00"}],
                dh_emi=datetime(2027, 3, 2),
            )
            self.assertIsNone(ap)

    def test_shadow_calcula_sem_injetar(self):
        env = {
            "AGRO_RT_SN_MODO": "shadow",
            "AGRO_RT_SN_P_IBS": "0.0068",
            "AGRO_RT_SN_P_CBS": "0.6132",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            ap = m.apurar_rt_sn_itens(
                [{"n_item": 1, "v_prod": "230.00"}],
                dh_emi=datetime(2026, 12, 5),
            )
            self.assertIsNotNone(ap)
            assert ap is not None
            self.assertFalse(ap.injeta_xml)
            self.assertEqual(ap.itens[0].v_cbs, Decimal("1.41"))
            self.assertEqual(ap.itens[0].v_ibs, Decimal("0.02"))

    def test_auto_antes_da_data_nao_injeta(self):
        env = {
            "AGRO_RT_SN_MODO": "auto",
            "AGRO_RT_SN_OBRIGATORIO_DESDE": "2027-03-01",
            "AGRO_RT_SN_P_IBS": "0.0068",
            "AGRO_RT_SN_P_CBS": "0.6132",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            ap = m.apurar_rt_sn_itens(
                [{"n_item": 1, "v_prod": "100.00"}],
                dh_emi=datetime(2027, 2, 28),
            )
            # auto antes da data: não calcula
            self.assertIsNone(ap)

    def test_auto_na_data_injeta_se_tem_aliquota(self):
        env = {
            "AGRO_RT_SN_MODO": "auto",
            "AGRO_RT_SN_OBRIGATORIO_DESDE": "2027-03-01",
            "AGRO_RT_SN_P_IBS": "0.0068",
            "AGRO_RT_SN_P_CBS": "0.6132",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            ap = m.apurar_rt_sn_itens(
                [{"n_item": 1, "v_prod": "100.00"}],
                dh_emi=datetime(2027, 3, 1),
            )
            self.assertIsNotNone(ap)
            assert ap is not None
            self.assertTrue(ap.injeta_xml)
            self.assertFalse(ap.bloqueios)

    def test_force_sem_aliquota_bloqueia(self):
        env = {
            "AGRO_RT_SN_MODO": "force",
            "AGRO_RT_SN_P_IBS": "",
            "AGRO_RT_SN_P_CBS": "",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            # limpa aliases do decouple cache? reload do módulo + patch env
            ap = m.apurar_rt_sn_itens(
                [{"n_item": 1, "v_prod": "50.00"}],
                dh_emi=datetime(2026, 12, 5),
            )
            self.assertIsNotNone(ap)
            assert ap is not None
            self.assertTrue(ap.injeta_xml)
            self.assertTrue(any("AGRO_RT_SN_P_" in b for b in ap.bloqueios))


class ReformaTributariaSnCalculoTests(SimpleTestCase):
    def test_exemplo_oficial_230(self):
        """Base 230 → CBS 1,41 e IBS 0,02 (faixa 1 Anexo I)."""
        env = {
            "AGRO_RT_SN_MODO": "shadow",
            "AGRO_RT_SN_P_IBS": "0.0068",
            "AGRO_RT_SN_P_CBS": "0.6132",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            ap = m.apurar_rt_sn_itens([{"n_item": 1, "v_prod": "230.00"}])
            assert ap is not None
            self.assertEqual(ap.v_cbs_tot, Decimal("1.41"))
            self.assertEqual(ap.v_ibs_tot, Decimal("0.02"))

    def test_base_com_frete_e_desconto(self):
        from produtos.reforma_tributaria_sn_util import base_calculo_item

        bc = base_calculo_item(v_prod="100.00", v_frete="10.00", v_desc="5.00")
        self.assertEqual(bc, Decimal("105.00"))

    def test_cclass_deve_comecar_com_cst(self):
        from produtos.reforma_tributaria_sn_util import normalizar_classificacao_rt

        cst, cclass, cativ, _ = normalizar_classificacao_rt(
            {"cst_ibs_cbs": "410", "c_class_trib": "000001", "c_ativ_sn": "01"}
        )
        self.assertEqual(cst, "410")
        self.assertTrue(cclass.startswith("410"))
        self.assertEqual(cativ, "01")


class ReformaTributariaSnXmlTests(SimpleTestCase):
    def test_anexa_gtribsn_sem_gibscbs(self):
        env = {
            "AGRO_RT_SN_MODO": "force",
            "AGRO_RT_SN_P_IBS": "0.0068",
            "AGRO_RT_SN_P_CBS": "0.6132",
        }
        with mock.patch.dict("os.environ", env, clear=False):
            from importlib import reload
            import produtos.reforma_tributaria_sn_util as m

            reload(m)
            ap = m.apurar_rt_sn_itens([{"n_item": 1, "v_prod": "230.00"}])
            assert ap is not None
            item = ap.itens[0]

            imposto = ET.Element(f"{{{NS}}}imposto")
            m.anexar_ibscbs_item_sn(imposto, item)
            erros = m.validar_estrutura_item_xml(imposto)
            self.assertEqual(erros, [])

            xml = ET.tostring(imposto, encoding="unicode")
            self.assertIn("gTribSN", xml)
            self.assertIn("gCBSSN", xml)
            self.assertIn("gIBSSN", xml)
            self.assertNotIn("gIBSCBS>", xml)
            self.assertIn(">000</", xml)
            self.assertIn(">000001</", xml)
            cst_el = imposto.find(f".//{{{NS}}}CST")
            self.assertIsNotNone(cst_el)
            self.assertEqual(cst_el.text, "000")

            total = ET.Element(f"{{{NS}}}total")
            m.anexar_ibscbstot_sn(total, ap)
            tot_xml = ET.tostring(total, encoding="unicode")
            self.assertIn("IBSCBSTot", tot_xml)
            self.assertIn(">0.02</", tot_xml)
            self.assertIn(">1.41</", tot_xml)
            self.assertEqual(total.find(f".//{{{NS}}}vIBSSN").text, "0.02")
            self.assertEqual(total.find(f".//{{{NS}}}vCBSSN").text, "1.41")

    def test_cativ_no_prod(self):
        from produtos.reforma_tributaria_sn_util import anexar_c_ativ_sn_prod

        prod = ET.Element(f"{{{NS}}}prod")
        ET.SubElement(prod, f"{{{NS}}}indTot").text = "1"
        anexar_c_ativ_sn_prod(prod, "01")
        self.assertEqual(prod.find(f"{{{NS}}}cAtivSN").text, "01")
