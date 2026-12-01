"""DELIVERY-EMB-BUSCA — outros tamanhos usam o motor padrão (nome + GM)."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase


class DeliveryEmbalagensBuscaTests(SimpleTestCase):
    def test_q_curto_vazio(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        self.assertEqual(listar_produtos_delivery_para_vinculo(q=""), [])
        self.assertEqual(listar_produtos_delivery_para_vinculo(q="a"), [])
        self.assertEqual(listar_produtos_delivery_para_vinculo(q="  x  "), [])

    def test_usa_motor_pdv_e_mapeia_campos(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        fake = [
            {
                "Id": "pid-10",
                "Codigo": "GM100",
                "CodigoNFe": "GM100-10",
                "Nome": "Racao Estimacao Ouro 10kg",
                "ValorVenda": 89.9,
                "Unidade": "UN",
            },
            {
                "Id": "pid-15",
                "CodigoNFe": "GM100-15",
                "Nome": "Racao Estimacao Ouro 15kg",
                "ValorVenda": 120,
            },
            {"Id": "", "Nome": "lixo", "ValorVenda": 1},
            {"Id": "none", "Nome": "lixo2", "ValorVenda": 2},
        ]
        qs = MagicMock()
        qs.filter.return_value = []
        with (
            patch(
                "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
                return_value=fake,
            ) as motor,
            patch(
                "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
            ) as objects,
        ):
            objects.filter.return_value = []
            out = listar_produtos_delivery_para_vinculo(
                q="Racao estimacao ouro", limite=40
            )
        motor.assert_called_once()
        self.assertEqual(motor.call_args.args[0], "Racao estimacao ouro")
        self.assertEqual(len(out), 2)
        self.assertEqual(out[0]["id"], "pid-10")
        self.assertEqual(out[0]["codigo"], "GM100-10")
        self.assertEqual(out[0]["nome"], "Racao Estimacao Ouro 10kg")
        self.assertEqual(out[0]["preco"], 89.9)
        self.assertEqual(out[0]["unidade"], "UN")
        self.assertEqual(out[1]["id"], "pid-15")
        self.assertEqual(out[1]["codigo"], "GM100-15")

    def test_enriquece_titulo_e_peso_do_overlay(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        fake = [
            {
                "Id": "pid-a",
                "CodigoNFe": "GM9-1",
                "Nome": "Nome cadastro",
                "ValorVenda": 10,
            }
        ]
        ov = MagicMock()
        ov.produto_externo_id = "pid-a"
        ov.nome = "Nome cadastro"
        ov.codigo_nfe = "GM9-1"
        ov.preco_venda = 10
        ov.unidade = "UN"
        ov.cadastro_extras = {
            "delivery": {
                "titulo": "Estimacao Ouro | Premium",
                "peso_texto": "15 kg",
            }
        }
        with (
            patch(
                "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
                return_value=fake,
            ),
            patch(
                "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
            ) as objects,
        ):
            objects.filter.return_value = [ov]
            out = listar_produtos_delivery_para_vinculo(q="GM9-1", limite=10)
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["nome"], "Estimacao Ouro | Premium")
        self.assertEqual(out[0]["peso_texto"], "15 kg")
        self.assertEqual(out[0]["codigo"], "GM9-1")

    def test_motor_vazio_retorna_vazio(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        with patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=[],
        ):
            self.assertEqual(
                listar_produtos_delivery_para_vinculo(q="GM1546-25"), []
            )
