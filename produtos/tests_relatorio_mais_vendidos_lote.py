"""Mais vendidos: Por saco e Por pacote abrem sem consultar o cadastro produto a produto."""
from datetime import datetime, timedelta
from decimal import Decimal
from time import perf_counter

from django.db import connection
from django.test import Client, TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from produtos.models import ItemVendaAgro, Produto, ProdutoGestaoOverlayAgro, VendaAgro
from produtos.relatorios_vendas_util import mapa_produtos_meta, ranking_produtos


N_PROD = 400
LIMITE_SEGUNDOS = 3.0


class RelatorioMaisVendidosLoteTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        agora = timezone.now()
        cls.desde = timezone.make_aware(datetime(2020, 1, 1))
        cls.ate = timezone.make_aware(datetime(2027, 1, 1, 23, 59, 59))
        produtos = [
            Produto(
                codigo_interno=f"GM{i:04d}",
                codigo_nfe=f"GM{i:04d}",
                nome=f"Racao lote {i}",
                produto_externo_id=f"lote-pid-{i}",
                erp_produto_id=str(700000 + i),
                categoria="Rações",
            )
            for i in range(N_PROD)
        ]
        Produto.objects.bulk_create(produtos)
        venda = VendaAgro.objects.create(
            cliente_nome="Lote relatorio",
            total=Decimal("4000.00"),
            forma_pagamento="Dinheiro",
            deposito="centro",
        )
        VendaAgro.objects.filter(pk=venda.pk).update(criado_em=agora - timedelta(days=40))
        ItemVendaAgro.objects.bulk_create(
            [
                ItemVendaAgro(
                    venda=venda,
                    produto_id_externo=f"lote-pid-{i}",
                    codigo=f"GM{i:04d}",
                    quantidade=1,
                    valor_total=Decimal("10.00"),
                )
                for i in range(N_PROD)
            ]
        )
        # Venda antiga com ID ERP, como os 19 códigos.
        venda_erp = VendaAgro.objects.create(
            cliente_nome="Lote erp",
            total=Decimal("10.00"),
            forma_pagamento="Dinheiro",
            deposito="centro",
        )
        VendaAgro.objects.filter(pk=venda_erp.pk).update(criado_em=agora - timedelta(days=400))
        ItemVendaAgro.objects.create(
            venda=venda_erp,
            produto_id_externo="700000",
            codigo="GM0000",
            quantidade=1,
            valor_total=Decimal("10.00"),
        )

        Produto.objects.create(
            codigo_interno="GMSACO",
            codigo_nfe="GMSACO",
            nome="Milho saco",
            produto_externo_id="lote-saco",
        )
        Produto.objects.create(
            codigo_interno="GMPCT",
            codigo_nfe="GMPCT",
            nome="Milho pacote",
            produto_externo_id="lote-pct",
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="lote-pct",
            nome="Milho pacote",
            cadastro_extras={
                "custo_familia": {
                    "ativo": True,
                    "pai_produto_id": "lote-saco",
                    "kg_pai": 47,
                    "kg_filho": 5,
                    "auto_sync": True,
                }
            },
        )
        venda_fam = VendaAgro.objects.create(
            cliente_nome="Lote familia",
            total=Decimal("850.00"),
            forma_pagamento="Dinheiro",
            deposito="centro",
        )
        VendaAgro.objects.filter(pk=venda_fam.pk).update(criado_em=agora - timedelta(days=2))
        ItemVendaAgro.objects.create(
            venda=venda_fam,
            produto_id_externo="lote-saco",
            codigo="GMSACO",
            quantidade=10,
            valor_total=Decimal("800.00"),
        )
        ItemVendaAgro.objects.create(
            venda=venda_fam,
            produto_id_externo="lote-pct",
            codigo="GMPCT",
            quantidade=2,
            valor_total=Decimal("50.00"),
        )

    def test_meta_em_lote_nao_consulta_um_a_um(self):
        ids = [f"lote-pid-{i}" for i in range(N_PROD)] + [str(700000 + i) for i in range(20)]
        with CaptureQueriesContext(connection) as ctx:
            meta = mapa_produtos_meta(ids)
        self.assertEqual(meta["lote-pid-0"]["codigo"], "GM0000")
        self.assertEqual(meta["700000"]["codigo"], "GM0000")
        self.assertLessEqual(
            len(ctx.captured_queries),
            12,
            f"meta fez {len(ctx.captured_queries)} consultas; o lote não pode voltar ao loop por produto",
        )

    def _ranking(self, visao):
        t0 = perf_counter()
        rows = ranking_produtos(
            self.desde,
            self.ate,
            limite=0,
            somar_familia=True,
            visao_familia=visao,
        )
        return rows, perf_counter() - t0

    def test_por_saco_e_por_pacote_periodo_longo_abre_rapido(self):
        saco, t_saco = self._ranking("saco")
        pacote, t_pacote = self._ranking("pacote")
        self.assertLess(t_saco, LIMITE_SEGUNDOS, f"Por saco levou {t_saco:.3f}s")
        self.assertLess(t_pacote, LIMITE_SEGUNDOS, f"Por pacote levou {t_pacote:.3f}s")

        por_saco = {r["produto_id"]: r for r in saco}
        por_pacote = {r["produto_id"]: r for r in pacote}
        self.assertNotIn("lote-pct", por_saco)
        self.assertIn("lote-saco", por_saco)
        self.assertAlmostEqual(por_saco["lote-saco"]["valor"], 850, places=2)
        self.assertIn("lote-pct", por_pacote)
        self.assertAlmostEqual(por_pacote["lote-saco"]["valor"], 800, places=2)
        self.assertAlmostEqual(por_pacote["lote-pct"]["valor"], 50, places=2)
        self.assertAlmostEqual(
            por_pacote["lote-saco"]["valor"] + por_pacote["lote-pct"]["valor"],
            850,
            places=2,
        )
        self.assertGreaterEqual(len(saco), N_PROD)
        self.assertGreaterEqual(len(pacote), N_PROD)

        print(f"TEMPO Por saco {t_saco:.3f}s · Por pacote {t_pacote:.3f}s")

    def test_tela_mais_vendidos_abre_nas_duas_visoes(self):
        with override_settings(ALLOWED_HOSTS=["testserver", "127.0.0.1", "localhost", "*"]):
            client = Client()
            for familia in ("saco", "pacote"):
                t0 = perf_counter()
                resp = client.get(
                    reverse("relatorios_mais_vendidos"),
                    {
                        "familia": familia,
                        "periodo": "custom",
                        "de": "2020-01-01",
                        "ate": "2027-01-01",
                    },
                )
                dt = perf_counter() - t0
                self.assertEqual(resp.status_code, 200, familia)
                self.assertLess(dt, LIMITE_SEGUNDOS, f"tela {familia} levou {dt:.3f}s")
                print(f"TEMPO tela {familia} {dt:.3f}s")
