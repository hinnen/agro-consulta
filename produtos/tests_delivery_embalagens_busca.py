"""DELIVERY-EMB-BUSCA — outros tamanhos: motor PDV + peso do cadastro (não 1kg fantasma)."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase


class DeliveryPesoVinculoTests(SimpleTestCase):
    def test_etiqueta_e_nome_e_gm(self):
        from produtos.catalogo_delivery_util import (
            inferir_peso_texto_vinculo,
            peso_texto_de_codigo_gm,
            peso_texto_de_etiqueta,
            peso_texto_de_nome,
        )

        self.assertEqual(peso_texto_de_etiqueta("15"), "15 kg")
        self.assertEqual(peso_texto_de_etiqueta("15kg"), "15 kg")
        self.assertEqual(peso_texto_de_nome("Racao Origens 15kg adulto"), "15 kg")
        self.assertEqual(peso_texto_de_codigo_gm("GM0023-15"), "15 kg")
        self.assertEqual(peso_texto_de_codigo_gm("GM0023-15S"), "15 kg")
        self.assertEqual(peso_texto_de_codigo_gm("GM0023-1"), "1 kg")
        self.assertEqual(peso_texto_de_codigo_gm("AVE-X"), "")

        # Delivery diz 1kg, cadastro diz 15 → cadastro vence
        self.assertEqual(
            inferir_peso_texto_vinculo(
                peso_etiqueta="15",
                nome="Racao 15kg",
                codigo_gm="GM0023-15",
                delivery_peso="1kg",
            ),
            "15 kg",
        )
        # Sem cadastro de peso → usa Delivery
        self.assertEqual(
            inferir_peso_texto_vinculo(
                peso_etiqueta="",
                nome="Ave canário",
                codigo_gm="AVE99",
                delivery_peso="Pacote",
            ),
            "Pacote",
        )
        # Ave sem peso em lugar nenhum → vazio (não inventa 1 kg)
        self.assertEqual(
            inferir_peso_texto_vinculo(
                peso_etiqueta="",
                nome="Ave canário",
                codigo_gm="AVE99",
                delivery_peso="",
            ),
            "",
        )
        # Só GM-15
        self.assertEqual(
            inferir_peso_texto_vinculo(
                peso_etiqueta="",
                nome="Origens Adulto Carne E Frango 1Kg",
                codigo_gm="GM0023-15",
                delivery_peso="1kg",
            ),
            "15 kg",
        )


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
        self.assertEqual(out[0]["peso_texto"], "10 kg")
        self.assertEqual(out[0]["preco"], 89.9)
        self.assertEqual(out[0]["unidade"], "UN")
        self.assertEqual(out[1]["id"], "pid-15")
        self.assertEqual(out[1]["codigo"], "GM100-15")
        self.assertEqual(out[1]["peso_texto"], "15 kg")

    def test_cadastro_vence_delivery_1kg_errado(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        fake = [
            {
                "Id": "pid-a",
                "CodigoNFe": "GM0023-15",
                "Nome": "Racao origens adulto raças pequenas Carne Cereais 15kg",
                "ValorVenda": 169.9,
            }
        ]
        ov = MagicMock()
        ov.produto_externo_id = "pid-a"
        ov.nome = "Racao origens adulto raças pequenas Carne Cereais 15kg"
        ov.codigo_nfe = "GM0023-15"
        ov.peso_etiqueta = "15"
        ov.preco_venda = 169.9
        ov.unidade = "UN"
        ov.cadastro_extras = {
            "delivery": {
                "titulo": "Origens Adulto Raças Pequenas Carne E Frango 1Kg",
                "peso_texto": "1kg",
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
            out = listar_produtos_delivery_para_vinculo(q="gm0023", limite=10)
        self.assertEqual(len(out), 1)
        self.assertIn("15kg", out[0]["nome"])
        self.assertEqual(out[0]["peso_texto"], "15 kg")
        self.assertEqual(out[0]["codigo"], "GM0023-15")

    def test_titulo_vitrine_nao_substitui_nome_cadastro(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        fake = [
            {
                "Id": "pid-a",
                "CodigoNFe": "GM9-1",
                "Nome": "Nome cadastro 1kg",
                "ValorVenda": 10,
            }
        ]
        ov = MagicMock()
        ov.produto_externo_id = "pid-a"
        ov.nome = "Nome cadastro 1kg"
        ov.codigo_nfe = "GM9-1"
        ov.peso_etiqueta = ""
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
        self.assertEqual(out[0]["nome"], "Nome cadastro 1kg")
        self.assertEqual(out[0]["peso_texto"], "1 kg")

    def test_motor_vazio_retorna_vazio(self):
        from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo

        with patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=[],
        ):
            self.assertEqual(
                listar_produtos_delivery_para_vinculo(q="GM1546-25"), []
            )
