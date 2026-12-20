"""Lista de clientes do PDV: cartão em lote, mesmo JSON e mesmo cache."""
from __future__ import annotations

from django.conf import settings
from django.core.cache import cache
from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext

from produtos.models import ClienteAgro, ClienteCartaoAgro
from produtos.views import API_LIST_CUSTOMERS_CACHE_KEY


@override_settings(
    CACHES={
        "default": {
            "BACKEND": "django.core.cache.backends.locmem.LocMemCache",
            "LOCATION": "teste-api-list-customers-lote",
        }
    }
)
class ApiListCustomersLoteTests(TestCase):
    def setUp(self):
        engine = settings.DATABASES["default"]["ENGINE"]
        self.assertIn("sqlite", engine)
        self.assertIn("test", str(settings.DATABASES["default"]["NAME"]))
        self.assertIn("locmem", settings.CACHES["default"]["BACKEND"])
        cache.clear()
        cache.delete(API_LIST_CUSTOMERS_CACHE_KEY)
        self.ana = ClienteAgro.objects.create(nome="Ana", whatsapp="13911110001")
        self.bia = ClienteAgro.objects.create(nome="Bia", whatsapp="13911110002")
        self.inativo = ClienteAgro.objects.create(
            nome="Inativo", whatsapp="13911110003", ativo=False
        )
        ClienteCartaoAgro.objects.create(
            codigo="9810000000001", token="tok-ana-velho", cliente=self.ana, ativo=True
        )
        ClienteCartaoAgro.objects.create(
            codigo="9810000000002", token="tok-ana-novo", cliente=self.ana, ativo=True
        )
        ClienteCartaoAgro.objects.create(
            codigo="9810000000003", token="tok-bia-off", cliente=self.bia, ativo=False
        )

    def test_lista_lote_mesmo_formato_e_cartao_recente(self):
        with CaptureQueriesContext(connection) as ctx:
            resp = self.client.get("/api/listar-clientes/")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertIn("clientes", data)
        self.assertTrue(set(data.keys()) <= {"clientes", "contagem_fontes"})
        nomes = [row["nome"] for row in data["clientes"]]
        self.assertEqual(nomes, ["Ana", "Bia"])
        por_nome = {row["nome"]: row for row in data["clientes"]}
        self.assertEqual(por_nome["Ana"]["cartao_codigo"], "9810000000002")
        self.assertEqual(por_nome["Bia"]["cartao_codigo"], "")
        self.assertIn("cliente_agro_pk", por_nome["Ana"])
        self.assertIn("saldo_cashback", por_nome["Ana"])
        cartao_q = [
            q["sql"] for q in ctx.captured_queries if "clientecartao" in q["sql"].lower()
        ]
        self.assertEqual(len(cartao_q), 1)

    def test_cache_segunda_chamada_sem_consulta(self):
        first = self.client.get("/api/listar-clientes/")
        self.assertEqual(first.status_code, 200)
        with CaptureQueriesContext(connection) as ctx:
            second = self.client.get("/api/listar-clientes/")
        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.json(), first.json())
        self.assertEqual(len(ctx), 0)
