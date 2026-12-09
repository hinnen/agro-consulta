import json
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.db import IntegrityError
from django.test import Client, RequestFactory, SimpleTestCase, TestCase
from django.urls import reverse

from produtos.models import PlanogramaExpositor, ProdutoGestaoOverlayAgro

from produtos.planograma_medidas import aplicar_planograma_em_extras, ler_planograma
from produtos.planograma_views import (
    api_planograma_produtos,
    completar_medidas_do_cadastro,
    normalizar_codigo_planograma,
    planograma_pagina,
    projetar_candidatos,
)


class PlanogramaCodigoTests(SimpleTestCase):
    def test_zero_gm_e_bip_230(self):
        self.assertEqual(normalizar_codigo_planograma("0123456789012"), "0123456789012")
        self.assertEqual(normalizar_codigo_planograma("gm0037-1"), "GM0037-1")
        self.assertEqual(normalizar_codigo_planograma("200000001556"), "2300000001556")
        self.assertEqual(normalizar_codigo_planograma("2300000001479"), "2300000001479")
        self.assertEqual(normalizar_codigo_planograma("http://localhost/api"), "")

    def test_projeta_so_o_que_a_tela_usa(self):
        row = {
            "id": "p-1",
            "nome": "Shampoo 3 em 1",
            "categoria": "Higiene",
            "codigo": "GM0037-1",
            "codigo_barras": "0123456789012",
            "index_codigos": ["7891111111111"],
            "preco_custo": 100,
            "saldo_total": 10,
        }
        rows = [
            row,
            {**row, "id": "p-2", "codigo_barras": "0123456789013", "index_codigos": ["0123456789012"]},
            {**row, "id": "p-3", "inativo": True},
        ]
        result = projetar_candidatos(rows, "0123456789012")
        self.assertEqual(
            [(item["id"], item["correspondencia"]) for item in result],
            [("p-1", "principal"), ("p-2", "indice")],
        )
        self.assertEqual(result[0]["nome"], "Shampoo 3 em 1")
        self.assertNotIn("preco_custo", result[0])
        self.assertIsNone(result[0]["medidas"])
        self.assertEqual(len(projetar_candidatos(rows, "GM0037-1")), 2)
        self.assertEqual(projetar_candidatos(rows, "0123456789"), [])

    def test_codigo_invalido_nao_consulta(self):
        request = RequestFactory().get("/api/planograma/produtos", {"codigo": "a"})
        request.user = type("U", (), {"is_authenticated": True})()
        response = api_planograma_produtos(request)
        self.assertEqual(response.status_code, 400)

    def test_busca_devolve_nome_e_esconde_preco(self):
        request = RequestFactory().get("/api/planograma/produtos", {"codigo": "0123456789012"})
        request.user = type("U", (), {"is_authenticated": True})()
        row = {
            "id": "p-1",
            "nome": "Shampoo laranja",
            "categoria": "Higiene",
            "codigo": "GM1",
            "codigo_barras": "0123456789012",
            "preco_venda": 12.5,
            "preco_custo": 4,
            "saldo_total": 9,
        }
        with patch("produtos.planograma_views.buscar", return_value=[row]) as busca:
            response = api_planograma_produtos(request)
        self.assertEqual(response.status_code, 200)
        busca.assert_called_once_with("0123456789012", limit=25, inativos=False)
        body = json.loads(response.content)
        self.assertEqual(body["produtos"][0]["nome"], "Shampoo laranja")
        self.assertEqual(body["produtos"][0]["categoria"], "Higiene")
        self.assertEqual(body["produtos"][0]["preco"], "R$ 12,50")
        self.assertNotIn("preco_custo", body["produtos"][0])
        self.assertNotIn("saldo_total", body["produtos"][0])

    def test_busca_por_nome_usa_o_mesmo_motor(self):
        request = RequestFactory().get("/api/planograma/produtos", {"codigo": "abacate"})
        request.user = type("U", (), {"is_authenticated": True})()
        row = {
            "id": "p-9",
            "nome": "Abacate Catnip",
            "categoria": "Brinquedos",
            "codigo": "GM4000",
            "codigo_barras": "7890000000000",
        }
        with patch("produtos.planograma_views.buscar", return_value=[row]) as busca:
            response = api_planograma_produtos(request)
        self.assertEqual(response.status_code, 200)
        busca.assert_called_once_with("abacate", limit=25, inativos=False)
        body = json.loads(response.content)
        self.assertEqual(body["produtos"][0]["correspondencia"], "nome")
        self.assertEqual(body["produtos"][0]["nome"], "Abacate Catnip")

    def test_medidas_voltam_na_busca_e_gravam_no_extra(self):
        row = {
            "id": "p-1",
            "nome": "Shampoo",
            "categoria": "Higiene",
            "marca": "Pet",
            "unidade": "UN",
            "peso_etiqueta": "500 ml",
            "prateleira": "H1",
            "codigo_barras": "0123456789012",
            "cadastro_extras": {
                "planograma": {
                    "largura_cm": "9,5",
                    "altura_cm": 24,
                    "profundidade_cm": 5,
                    "exposicao": "tray",
                    "unidades": 3,
                }
            },
        }
        result = projetar_candidatos([row], "0123456789012")
        self.assertEqual(result[0]["marca"], "Pet")
        self.assertEqual(result[0]["medidas"]["largura_cm"], 9.5)
        extras = {"kit": {"usar": True}}
        self.assertIsNone(aplicar_planograma_em_extras(extras, row["cadastro_extras"]["planograma"]))
        self.assertEqual(ler_planograma(extras)["unidades"], 3)
        self.assertTrue(extras["kit"]["usar"])
        self.assertIsNone(aplicar_planograma_em_extras(extras, {}))
        self.assertNotIn("planograma", extras)

    def test_busca_pega_medidas_no_overlay(self):
        class Ov:
            produto_externo_id = "p-9"
            cadastro_extras = {
                "prateleira": "A1",
                "planograma": {
                    "largura_cm": 8,
                    "altura_cm": 10,
                    "profundidade_cm": 4,
                    "exposicao": "hook",
                    "unidades": 2,
                },
            }

        class QS:
            def only(self, *args):
                return self

            def __iter__(self):
                return iter([Ov()])

        with patch("produtos.models.ProdutoGestaoOverlayAgro") as modelo:
            modelo.objects.filter.return_value = QS()
            out = completar_medidas_do_cadastro([{"id": "p-9", "medidas": None, "prateleira": ""}])
        self.assertEqual(out[0]["medidas"]["exposicao"], "hook")
        self.assertEqual(out[0]["prateleira"], "A1")

    def test_pagina_tem_a_busca(self):
        request = RequestFactory().get("/planograma/")
        request.user = type("U", (), {"is_authenticated": True})()
        response = planograma_pagina(request)
        self.assertEqual(response.status_code, 200)
        html = response.content.decode("utf-8")
        self.assertIn("Cadastro do planograma", html)
        self.assertIn("/api/planograma/produtos?codigo=", html)
        self.assertIn("/api/planograma/expositores", html)
        self.assertIn("Medidas do cadastro (aba 8) carregadas", html)
        self.assertIn("applyMeasures", html)

    def test_post_nao_passa(self):
        request = RequestFactory().post("/api/planograma/produtos", {"codigo": "0123456789012"})
        request.user = type("U", (), {"is_authenticated": True})()
        response = api_planograma_produtos(request)
        self.assertEqual(response.status_code, 405)


class PlanogramaExpositorTests(TestCase):
    def setUp(self):
        self.usuario = get_user_model().objects.create_user(username="planograma")
        self.client.force_login(self.usuario)
        self.lista = reverse("api_planograma_expositores")
        resposta = self.client.post(self.lista, {"nome": "Expositor Pet"}, content_type="application/json")
        self.expositor_id = resposta.json()["id"]
        self.expositor = reverse("api_planograma_expositor", args=[self.expositor_id])
        self.item = {
            "agroId": "p-1", "barcode": "0123456789012", "name": "Shampoo",
            "category": "Higiene", "width": 9.5, "height": 24, "depth": 5,
            "display": "tray", "quantity": 3,
        }

    def salvar(self, **dados):
        return self.client.post(
            self.expositor, {"produto": {**self.item, **dados}}, content_type="application/json",
        )

    def test_salva_no_cadastro_e_reabre_em_sessao_independente(self):
        self.assertEqual(self.salvar().status_code, 200)
        self.assertEqual(self.salvar(quantity=5).status_code, 200)
        outra_sessao = Client()
        outra_sessao.force_login(self.usuario)
        lista = outra_sessao.get(self.lista).json()["expositores"]
        self.assertEqual(lista, [{"id": self.expositor_id, "nome": "Expositor Pet"}])
        produtos = outra_sessao.get(self.expositor).json()["produtos"]
        self.assertEqual(len(produtos), 1)
        self.assertEqual(produtos[0]["barcode"], "0123456789012")
        self.assertEqual(produtos[0]["quantity"], 5)
        overlay = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="p-1")
        self.assertEqual(overlay.cadastro_extras["planograma"]["unidades"], 5)

    def test_isola_expositores_e_contas(self):
        self.salvar()
        outro_id = self.client.post(self.lista, {"nome": "Outro"}, content_type="application/json").json()["id"]
        outro = reverse("api_planograma_expositor", args=[outro_id])
        self.client.post(outro, {"produto": {**self.item, "quantity": 9}}, content_type="application/json")
        self.assertEqual(self.client.get(self.expositor).json()["produtos"][0]["quantity"], 3)
        outra_conta = get_user_model().objects.create_user(username="outra-loja")
        self.client.force_login(outra_conta)
        self.assertEqual(self.client.get(self.lista).json()["expositores"], [])
        self.assertEqual(self.client.get(self.expositor).status_code, 404)
        self.assertEqual(self.salvar(quantity=8).status_code, 404)

    def test_importacao_antiga_preserva_item_salvo_e_nao_edita_cadastro(self):
        self.salvar()
        registros = [{**self.item, "quantity": 10}, {**self.item, "agroId": "p-2"}]
        resposta = self.client.post(self.expositor, {"produtos": registros}, content_type="application/json")
        self.assertEqual([(item["agroId"], item["quantity"]) for item in resposta.json()["produtos"]],
                         [("p-1", 3), ("p-2", 3)])
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="p-2").exists())

    def test_falha_reverte_gravacao_no_cadastro(self):
        self.client.raise_request_exception = False
        with patch.object(PlanogramaExpositor, "save", side_effect=IntegrityError("falha de teste")):
            self.assertEqual(self.salvar().status_code, 500)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="p-1").exists())
        self.assertEqual(self.client.get(self.expositor).json()["produtos"], [])
