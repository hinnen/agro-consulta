from django.test import RequestFactory, SimpleTestCase

from produtos.planograma_views import normalizar_codigo_planograma, projetar_candidatos
from produtos.planograma_views import api_planograma_produtos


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
        self.assertEqual(
            list(result[0].keys()),
            ["id", "nome", "categoria", "codigo", "codigoBarras", "correspondencia"],
        )
        self.assertEqual(len(projetar_candidatos(rows, "GM0037-1")), 2)
        self.assertEqual(projetar_candidatos(rows, "0123456789"), [])

    def test_codigo_invalido_nao_consulta(self):
        request = RequestFactory().get("/api/planograma/produtos", {"codigo": "abc"})
        request.user = type("U", (), {"is_authenticated": True})()
        response = api_planograma_produtos(request)
        self.assertEqual(response.status_code, 400)
