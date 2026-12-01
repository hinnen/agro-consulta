"""Delivery: cadastro inativo não aparece na vitrine."""
from __future__ import annotations

from decimal import Decimal
from unittest.mock import patch

from django.test import SimpleTestCase

from produtos.catalogo_delivery_util import (
    cadastro_permite_vitrine_delivery,
    listar_itens_catalogo,
)
from produtos.models import Produto, ProdutoGestaoOverlayAgro


class CadastroInativoDeliveryTests(SimpleTestCase):
    def test_helper_bloqueia_ativo_exibicao_false(self):
        ov = ProdutoGestaoOverlayAgro(produto_externo_id="x", ativo_exibicao=False)
        self.assertFalse(cadastro_permite_vitrine_delivery(ov=ov, pg=None))

    def test_helper_bloqueia_cadastro_inativo(self):
        pg = Produto(
            produto_externo_id="x",
            nome="x",
            ativo=True,
            cadastro_inativo=True,
        )
        self.assertFalse(cadastro_permite_vitrine_delivery(ov=None, pg=pg))

    def test_helper_bloqueia_ativo_false(self):
        pg = Produto(
            produto_externo_id="x",
            nome="x",
            ativo=False,
            cadastro_inativo=False,
        )
        self.assertFalse(cadastro_permite_vitrine_delivery(ov=None, pg=pg))

    def test_helper_permite_ativo(self):
        ov = ProdutoGestaoOverlayAgro(produto_externo_id="x", ativo_exibicao=True)
        pg = Produto(
            produto_externo_id="x",
            nome="x",
            ativo=True,
            cadastro_inativo=False,
        )
        self.assertTrue(cadastro_permite_vitrine_delivery(ov=ov, pg=pg))

    def test_listar_esconde_inativo_mesmo_com_delivery_ativo(self):
        ov = ProdutoGestaoOverlayAgro(
            produto_externo_id="AGRO-INAT",
            nome="Racao inativa 10kg",
            codigo_nfe="GM0023-10",
            preco_venda=Decimal("129.90"),
            ativo_exibicao=False,
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "titulo": "Origens Adulto Raças Pequenas Carne E Frango 1Kg",
                    "peso_texto": "1kg",
                    "categoria_id": 0,
                    "embalagens": [],
                }
            },
        )
        pg = Produto(
            produto_externo_id="AGRO-INAT",
            nome="Racao inativa 10kg",
            ativo=False,
            cadastro_inativo=True,
            preco_venda=Decimal("129.90"),
        )

        class _OVQS:
            def exclude(self, *a, **k):
                return self

            def filter(self, *a, **k):
                return [ov]

        class _CatQS:
            def filter(self, *a, **k):
                return self

            def select_related(self, *a, **k):
                return []

        class _ProdQS:
            def filter(self, *a, **k):
                return [pg]

        with (
            patch(
                "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects",
                _OVQS(),
            ),
            patch(
                "produtos.catalogo_delivery_util.CatalogoDeliveryCategoria.objects",
                _CatQS(),
            ),
            patch("produtos.catalogo_delivery_util.Produto.objects", _ProdQS()),
            patch(
                "produtos.catalogo_delivery_util.mapa_saldos_operacionais_agro",
                return_value={},
            ),
        ):
            out = listar_itens_catalogo()
        self.assertEqual(out, [])
