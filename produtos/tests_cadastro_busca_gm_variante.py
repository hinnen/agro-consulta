"""Busca cadastro — GM com hífen (ex. GM0037-1) não deve casar barras «00371» de outro produto."""
from django.test import SimpleTestCase

from produtos.busca_filtro_pdv_util import filtrar_documentos_estilo_pdv
from produtos.cadastro_busca_codigo_util import (
    digitos_somente_barras_cadastro,
    q_codigo_exato_cadastro,
    termo_bate_codigos_produto,
    termo_gm_etiqueta_completa,
    variantes_gm_literal,
)


class CadastroBuscaGmVarianteTests(SimpleTestCase):
    def test_digitos_gm_nao_vira_barras_soltos(self):
        self.assertIsNone(digitos_somente_barras_cadastro("GM0037-1"))
        self.assertEqual(digitos_somente_barras_cadastro("7891234567890"), "7891234567890")

    def test_etiqueta_completa(self):
        self.assertTrue(termo_gm_etiqueta_completa("GM0037-1"))
        self.assertFalse(termo_gm_etiqueta_completa("GM0037"))

    def test_variantes_etiqueta_sem_gm00371_colapsado(self):
        v = variantes_gm_literal("GM0037-1")
        self.assertIn("gm0037-1", v)
        self.assertNotIn("gm00371", v)

    def test_q_codigo_exato_nao_busca_barras_so_digitos(self):
        q = q_codigo_exato_cadastro("GM0037-1")
        self.assertIsNotNone(q)
        sql = str(q)
        self.assertNotIn("codigo_barras", sql)

    def test_gm0037_1_nao_bate_gm1097_1(self):
        self.assertFalse(
            termo_bate_codigos_produto(
                "GM0037-1",
                codigo_interno=None,
                codigo_nfe="GM1097-1",
                codigo_barras="00371",
            )
        )

    def test_gm0037_1_bate_exato(self):
        self.assertTrue(
            termo_bate_codigos_produto(
                "GM0037-1",
                codigo_interno=None,
                codigo_nfe="GM0037-1",
                codigo_barras=None,
            )
        )

    def test_filtrar_gm_etiqueta_remove_ivomec(self):
        docs = [
            {
                "Nome": "med. ivomec injetavel 1ml",
                "CodigoNFe": "GM1097-1",
                "CodigoBarras": "00371",
            }
        ]
        out = filtrar_documentos_estilo_pdv(docs, "GM0037-1")
        self.assertEqual(out, [])

    def test_gm37_vira_familia_gm0037_sem_outro_gm_nem_barras(self):
        from produtos.cadastro_busca_codigo_util import gm_base_familia

        self.assertEqual(gm_base_familia("gm37"), "GM0037")
        self.assertEqual(gm_base_familia("GM0037"), "GM0037")
        self.assertTrue(
            termo_bate_codigos_produto(
                "gm37", codigo_interno=None, codigo_nfe="GM0037", codigo_barras=None
            )
        )
        self.assertTrue(
            termo_bate_codigos_produto(
                "gm37", codigo_interno=None, codigo_nfe="GM0037-1", codigo_barras=None
            )
        )
        self.assertFalse(
            termo_bate_codigos_produto(
                "gm37", codigo_interno=None, codigo_nfe="GM3700", codigo_barras=None
            )
        )
        self.assertFalse(
            termo_bate_codigos_produto(
                "gm37", codigo_interno=None, codigo_nfe="GM8800", codigo_barras="0037"
            )
        )

    def test_gm0037_1_nao_bate_gm0037_10(self):
        self.assertFalse(
            termo_bate_codigos_produto(
                "GM0037-1",
                codigo_interno=None,
                codigo_nfe="GM0037-10",
                codigo_barras=None,
            )
        )
