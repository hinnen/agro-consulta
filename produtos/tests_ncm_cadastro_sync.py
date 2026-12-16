"""NCM comprovação no cadastro e leitura NFC-e."""
from __future__ import annotations

from decimal import Decimal
from unittest.mock import patch

from django.test import SimpleTestCase, TestCase

from produtos.ncm_cadastro_sync_util import sincronizar_ncm_comprovacao_cadastro
from produtos.nfce_fiscal_produto_util import fiscal_por_produto_id
from produtos.models import Produto, ProdutoGestaoOverlayAgro


class SincronizarNcmComprovacaoCadastroTests(SimpleTestCase):
    def test_aprova_ncm_fiscal_vazio_na_ficha(self):
        ex = {"fiscal": {"ncm": "25084090"}}
        out = sincronizar_ncm_comprovacao_cadastro(ex, ncm_fiscal="25084090", ficha_ncm_atual="")
        self.assertEqual(out, "25084090")
        self.assertTrue(ex["ncm_comprovacao"])
        self.assertEqual(ex["ncm_aprovado"], "25084090")

    def test_nao_troca_ncm_ja_comprovado_diferente(self):
        ex = {
            "fiscal": {"ncm": "23099020"},
            "ncm_aprovado": "25084090",
            "ncm_comprovacao": True,
        }
        out = sincronizar_ncm_comprovacao_cadastro(
            ex, ncm_fiscal="23099020", ficha_ncm_atual="25084090"
        )
        self.assertIsNone(out)
        self.assertEqual(ex["ncm_aprovado"], "25084090")


class FiscalPorProdutoNcmComprovacaoTests(TestCase):
    def test_sem_comprovacao_ncm_vazio_no_cupom(self):
        pid = "erp-ncm-sem-comp"
        p = Produto.objects.create(
            produto_externo_id=pid,
            nome="Areia teste",
            ncm="",
            preco_venda=Decimal("1"),
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=pid,
            cadastro_extras={
                "fiscal": {"ncm": "25084090", "csosn": "102", "cfop": "5102", "origem": "0"},
            },
        )
        fis = fiscal_por_produto_id(pid)
        self.assertEqual(fis.get("ncm"), "")

    def test_com_ficha_e_comprovacao_libera_ncm(self):
        pid = "erp-ncm-comp-ok"
        p = Produto.objects.create(
            produto_externo_id=pid,
            nome="Areia ok",
            ncm="25084090",
            preco_venda=Decimal("1"),
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=pid,
            cadastro_extras={
                "fiscal": {"ncm": "25084090", "csosn": "102", "cfop": "5102", "origem": "0"},
                "ncm_aprovado": "25084090",
                "ncm_comprovacao": True,
            },
        )
        with patch("produtos.catalogo_agro.obter_produto_model", return_value=p):
            fis = fiscal_por_produto_id(pid)
        self.assertEqual(fis.get("ncm"), "25084090")