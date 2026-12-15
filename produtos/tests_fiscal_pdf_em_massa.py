"""Fiscal PDF contador — regras e massa (separado do import NCM)."""
from __future__ import annotations

from decimal import Decimal

from django.test import SimpleTestCase, TestCase

from produtos.fiscal_pdf_contador_regras import resolver_fiscal_pdf
from produtos.fiscal_pdf_em_massa_util import aplicar_julgamento_em_produto, julgar_produto
from produtos.models import Produto, ProdutoGestaoOverlayAgro
from produtos.ncm_classificacao_util import NCM_LEGADO


class ResolverFiscalPdfTests(SimpleTestCase):
    def test_isento_milho(self):
        r = resolver_fiscal_pdf("10059010")
        self.assertEqual(r.csosn, "900")

    def test_st_fumo(self):
        r = resolver_fiscal_pdf("24031900")
        self.assertEqual(r.csosn, "500")

    def test_pet_ambiguo_conservador(self):
        r = resolver_fiscal_pdf("23091000", ambiguo_modo="conservador")
        self.assertEqual(r.csosn, "102")
        self.assertTrue(r.ambiguo)

    def test_pet_ambiguo_st(self):
        r = resolver_fiscal_pdf("23091000", ambiguo_modo="st")
        self.assertEqual(r.csosn, "500")

    def test_default_102(self):
        r = resolver_fiscal_pdf("87169090")
        self.assertEqual(r.csosn, "102")


class JulgarEAplicarTests(TestCase):
    def test_pula_sem_ncm_aprovado(self):
        p = Produto.objects.create(
            produto_externo_id="fiscal-pdf-1",
            nome="Teste",
            ncm="10059010",
            preco_venda=Decimal("1"),
        )
        j = julgar_produto(p, None, exigir_ncm_aprovado=True, incluir_legado=False, somente_vazio=True, forcar=False, ambiguo_modo="conservador")
        self.assertEqual(j["acao"], "pular")

    def test_aplica_csosn_900(self):
        p = Produto.objects.create(
            produto_externo_id="fiscal-pdf-2",
            nome="Milho",
            ncm="10059010",
            preco_venda=Decimal("1"),
        )
        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="fiscal-pdf-2",
            cadastro_extras={
                "ncm_aprovado": "10059010",
                "ncm_comprovacao": True,
                "fiscal": {"ncm": "10059010"},
            },
        )
        j = julgar_produto(p, ov, exigir_ncm_aprovado=True, incluir_legado=False, somente_vazio=True, forcar=False, ambiguo_modo="conservador")
        self.assertEqual(j["acao"], "aplicar")
        self.assertEqual(j["mudar"]["csosn"], "900")
        ok, _ = aplicar_julgamento_em_produto(p, ov, j, lote="teste")
        self.assertTrue(ok)
        ov.refresh_from_db()
        self.assertEqual(ov.cadastro_extras["fiscal"]["csosn"], "900")
        self.assertEqual(ov.cadastro_extras["fiscal"]["cfop"], "5102")
        p.refresh_from_db()
        self.assertEqual(p.ncm, "10059010")

    def test_pula_legado(self):
        p = Produto.objects.create(
            produto_externo_id="fiscal-pdf-3",
            nome="Legado",
            ncm=NCM_LEGADO,
            preco_venda=Decimal("1"),
        )
        j = julgar_produto(p, None, exigir_ncm_aprovado=False, incluir_legado=False, somente_vazio=True, forcar=False, ambiguo_modo="conservador")
        self.assertEqual(j["acao"], "pular")