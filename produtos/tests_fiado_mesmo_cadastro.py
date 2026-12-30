"""Fiado do mesmo cadastro não se parte pelo nome gravado no título."""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext

from produtos.fiado_credito_util import resumo_credito_fiado_cliente
from produtos.fiado_gestao_util import (
    _resolver_titulos_cobranca_pdv,
    baixar_cliente_fiado,
    listar_clientes_fiado,
    listar_titulos,
    valor_fiado_usado_cliente,
)
from produtos.fiado_recibo_util import saldo_aberto_cliente_fiado
from produtos.cliente_cartao_util import montar_ean13, nome_sem_cartao_do_cliente
from produtos.models import ClienteAgro, ClienteCartaoAgro, FiadoTituloAgro


def _titulo(cli, *, nome, bruto, venc, chave, codigo=""):
    return FiadoTituloAgro.objects.create(
        chave_unica=chave,
        cliente_agro=cli,
        cliente_nome=nome,
        cliente_codigo=codigo or (cli.externo_id or ""),
        numero_documento=chave,
        vencimento=venc,
        valor_bruto=Decimal(bruto),
        valor_pago=Decimal("0"),
        situacao=FiadoTituloAgro.Situacao.ABERTO,
        origem=FiadoTituloAgro.Origem.PDV,
    )


class FiadoMesmoCadastroTest(TestCase):
    def setUp(self):
        self.hoje = date.today()
        self.cli = ClienteAgro.objects.create(
            nome="005 Antonio Chagas",
            externo_id="cli-antonio",
            limite_fiado_local=Decimal("500.00"),
            ativo=True,
        )
        ClienteCartaoAgro.objects.create(
            cliente=self.cli,
            codigo=montar_ean13(9),
            token="tok-antonio-9",
            ativo=True,
        )
        self.vencido = _titulo(
            self.cli,
            nome="005 Antonio Chagas",
            bruto="138.00",
            venc=self.hoje - timedelta(days=13),
            chave="pdv:12769:1",
        )
        self.em_dia = _titulo(
            self.cli,
            nome="005 Antonio Chagas · 00009",
            bruto="225.00",
            venc=self.hoje + timedelta(days=6),
            chave="pdv:14343:1",
        )

    def test_pdv_soma_os_dois_nomes_e_avisa_o_vencido(self):
        cred = resumo_credito_fiado_cliente(
            self.cli.externo_id,
            cliente_agro_pk=self.cli.pk,
            cliente_nome="005 Antonio Chagas · 00009",
            valor_nova_venda_fiado=Decimal("200.00"),
        )
        self.assertEqual(cred["usado"], 363.0)
        self.assertEqual(cred["disponivel"], 137.0)
        self.assertTrue(cred["tem_vencido"])
        self.assertTrue(cred["bloqueado_nova_venda"])
        docs = {t["numero_documento"] for t in cred["titulos_vencidos"]}
        self.assertEqual(docs, {"pdv:12769:1"})
        self.assertTrue(cred["excede"])

    def test_gestao_lista_e_detalhe_juntam_o_cadastro(self):
        rows = listar_clientes_fiado()
        do_cli = [r for r in rows if r.get("cliente_agro_pk") == self.cli.pk]
        self.assertEqual(len(do_cli), 1)
        self.assertEqual(do_cli[0]["saldo_aberto"], 363.0)
        self.assertEqual(do_cli[0]["titulos_abertos"], 2)
        self.assertTrue(do_cli[0]["situacao_resumo"] == "vencido")
        tits = listar_titulos(cliente_agro_pk=self.cli.pk, situacao="abertos")
        self.assertEqual({t["numero_documento"] for t in tits}, {"pdv:12769:1", "pdv:14343:1"})
        so_nome = listar_titulos(cliente_nome="005 Antonio Chagas · 00009", situacao="abertos")
        self.assertEqual({t["id"] for t in so_nome}, {self.vencido.pk, self.em_dia.pk})
        outro_numero = listar_titulos(cliente_nome="005 Antonio Chagas · 00008", situacao="abertos")
        self.assertEqual(outro_numero, [])
        self.assertEqual(
            nome_sem_cartao_do_cliente("005 Antonio Chagas · 00009", self.cli),
            "005 Antonio Chagas",
        )
        self.assertEqual(
            nome_sem_cartao_do_cliente("005 Antonio Chagas · 00008", self.cli),
            "005 Antonio Chagas · 00008",
        )
        tits, total = _resolver_titulos_cobranca_pdv(
            modo="cliente",
            titulo_ids=[self.vencido.pk, self.em_dia.pk],
            cliente_nome="CONSUMIDOR NÃO IDENTIFICADO...",
            valor=Decimal("363.00"),
        )
        self.assertEqual({t.pk for t in tits}, {self.vencido.pk, self.em_dia.pk})
        self.assertEqual(total, Decimal("363.00"))

    def test_homonimo_nao_soma_nem_baixa_o_outro(self):
        outro = ClienteAgro.objects.create(
            nome="005 Antonio Chagas",
            externo_id="cli-antonio-2",
            limite_fiado_local=Decimal("500.00"),
            ativo=True,
        )
        alheio = _titulo(
            outro,
            nome="005 Antonio Chagas",
            bruto="50.00",
            venc=self.hoje - timedelta(days=2),
            chave="pdv:99999:1",
        )
        usado = valor_fiado_usado_cliente(cliente_agro_pk=self.cli.pk)
        self.assertEqual(usado, Decimal("363.00"))
        tits = listar_titulos(cliente_nome="005 Antonio Chagas", situacao="abertos")
        self.assertEqual(tits, [])
        self.assertEqual(
            saldo_aberto_cliente_fiado(cliente_agro_pk=self.cli.pk),
            Decimal("363.00"),
        )
        baixar_cliente_fiado(
            Decimal("363.00"),
            "Dinheiro",
            cliente_agro_pk=self.cli.pk,
            cliente_nome="005 Antonio Chagas",
            registrar_caixa=False,
        )
        alheio.refresh_from_db()
        self.vencido.refresh_from_db()
        self.em_dia.refresh_from_db()
        self.assertEqual(alheio.situacao, FiadoTituloAgro.Situacao.ABERTO)
        self.assertEqual(alheio.valor_pago, Decimal("0"))
        self.assertEqual(self.vencido.situacao, FiadoTituloAgro.Situacao.QUITADO)
        self.assertEqual(self.em_dia.situacao, FiadoTituloAgro.Situacao.QUITADO)

    def test_titulo_sem_cadastro_so_entra_se_o_nome_for_unico(self):
        solto = FiadoTituloAgro.objects.create(
            chave_unica="legado:1",
            cliente_agro=None,
            cliente_nome="005 Antonio Chagas",
            cliente_codigo="",
            numero_documento="legado-1",
            vencimento=self.hoje - timedelta(days=1),
            valor_bruto=Decimal("10.00"),
            situacao=FiadoTituloAgro.Situacao.ABERTO,
        )
        tits = listar_titulos(cliente_agro_pk=self.cli.pk, situacao="abertos")
        self.assertIn(solto.pk, {t["id"] for t in tits})
        ClienteAgro.objects.create(nome="005 Antonio Chagas", externo_id="cli-antonio-3", ativo=True)
        tits2 = listar_titulos(cliente_agro_pk=self.cli.pk, situacao="abertos")
        self.assertNotIn(solto.pk, {t["id"] for t in tits2})

    def test_consulta_do_pdv_nao_le_cartao_de_cada_cadastro(self):
        from produtos.cliente_cartao_util import montar_ean13

        for i in range(30):
            outro = ClienteAgro.objects.create(
                nome=f"Cliente volume {i}",
                externo_id=f"cli-vol-{i}",
                ativo=True,
            )
            ClienteCartaoAgro.objects.create(
                cliente=outro,
                codigo=montar_ean13(100 + i),
                token=f"tok-vol-{i}",
                ativo=True,
            )
        with CaptureQueriesContext(connection) as ctx:
            cred = resumo_credito_fiado_cliente(
                self.cli.externo_id,
                cliente_agro_pk=self.cli.pk,
                cliente_nome="005 Antonio Chagas · 00009",
            )
        self.assertEqual(cred["usado"], 363.0)
        self.assertEqual(cred["disponivel"], 137.0)
        cartao_por_cadastro = [
            q["sql"]
            for q in ctx.captured_queries
            if "produtos_clientecartaoagro" in q["sql"].lower()
            and "cliente_id" in q["sql"].lower()
            and " IN " not in q["sql"].upper()
        ]
        self.assertLessEqual(len(ctx.captured_queries), 40)
        self.assertLessEqual(len(cartao_por_cadastro), 2)
