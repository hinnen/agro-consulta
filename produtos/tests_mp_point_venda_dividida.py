"""Venda dividida no Point: as duas cobranças fecham juntas e o caixa não trava."""

from decimal import Decimal
from unittest.mock import MagicMock, patch

from django.test import RequestFactory, TestCase
from django.utils import timezone

from produtos.models import PdvMercadoPagoPointOrder, VendaAgro
from produtos.views_mp_point import (
    _mp_point_apos_venda_gravada,
    _mp_point_venda_cobre_pedido,
    mp_point_bloqueio_info,
)


def _req(session_key: str = "sessao-vila-1"):
    req = RequestFactory().post("/api/pdv/enviar-pedido-erp/")
    sess = MagicMock()
    sess.session_key = session_key
    sess.get.return_value = None
    sess.__contains__ = MagicMock(return_value=False)
    req.session = sess
    return req


class MpPointVendaDivididaTests(TestCase):
    def _pedido(self, *, mid, valor, status, venda=None, payload=None, sessao="sessao-vila-1"):
        return PdvMercadoPagoPointOrder.objects.create(
            external_reference=f"agro-{mid}",
            mp_order_id=mid,
            valor_cobrado=Decimal(valor),
            erp_payload=payload or {"pagamentos": [], "client_request_id": "venda-div-1"},
            django_session_key=sessao,
            status=status,
            venda=venda,
        )

    def _venda_dividida(self):
        return VendaAgro.objects.create(
            cliente_nome="Paulo cesar de Souza",
            total=Decimal("46.30"),
            forma_pagamento="Cartão de débito",
            pagamentos_json=[
                {"forma": "Cartão de débito", "valor": 23.15},
                {"forma": "PIX", "valor": 23.15},
            ],
            client_request_id="venda-div-1",
        )

    def test_finalizar_primeira_fecha_a_segunda(self):
        venda = self._venda_dividida()
        p1 = self._pedido(mid="ord-debito", valor="23.15", status=PdvMercadoPagoPointOrder.Status.PAID)
        p2 = self._pedido(mid="ord-pix", valor="23.15", status=PdvMercadoPagoPointOrder.Status.PAID)
        p1.status = PdvMercadoPagoPointOrder.Status.FINALIZED
        p1.venda = venda
        p1.save(update_fields=["status", "venda", "atualizado_em"])
        req = _req()
        _mp_point_apos_venda_gravada(
            req,
            p1,
            venda.pk,
            {
                "client_request_id": "venda-div-1",
                "pagamentos": [
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-debito"},
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-pix"},
                ],
                "mp_point_order_ids": ["ord-debito", "ord-pix"],
            },
            {"order_ids": ["ord-debito", "ord-pix"]},
        )
        p2.refresh_from_db()
        self.assertEqual(p2.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertEqual(p2.venda_id, venda.pk)
        self.assertIsNone(mp_point_bloqueio_info(_req()))

    def test_sobra_paga_de_venda_ja_gravada_nao_trava(self):
        venda = self._venda_dividida()
        self._pedido(
            mid="ord-debito",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.FINALIZED,
            venda=venda,
            payload={
                "client_request_id": "venda-div-1",
                "pagamentos": [
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-debito"},
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-pix"},
                ],
            },
        )
        leftover = self._pedido(
            mid="ord-pix",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            payload={"pagamentos": [{"valorPagamento": 23.15}], "client_request_id": "venda-div-1"},
        )
        self.assertEqual(_mp_point_venda_cobre_pedido(leftover), venda.pk)
        self.assertIsNone(mp_point_bloqueio_info(_req()))
        leftover.refresh_from_db()
        self.assertEqual(leftover.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertEqual(leftover.venda_id, venda.pk)
        self.assertEqual(VendaAgro.objects.count(), 1)

    def test_fallback_loja_antiga_soma_bate_com_a_venda(self):
        venda = self._venda_dividida()
        self._pedido(
            mid="ord-smart",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.FINALIZED,
            venda=venda,
            payload={"pagamentos": [{"valorPagamento": 23.15}]},
        )
        leftover = self._pedido(
            mid="ord-qr",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            payload={"pagamentos": [{"valorPagamento": 23.15}]},
        )
        self.assertEqual(_mp_point_venda_cobre_pedido(leftover), venda.pk)
        self.assertIsNone(mp_point_bloqueio_info(_req()))
        leftover.refresh_from_db()
        self.assertEqual(leftover.status, PdvMercadoPagoPointOrder.Status.FINALIZED)

    def test_orfao_de_verdade_continua_bloqueando(self):
        venda = self._venda_dividida()
        self._pedido(
            mid="ord-ok",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.FINALIZED,
            venda=venda,
            payload={"pagamentos": [{"valorPagamento": 23.15}]},
        )
        self._pedido(
            mid="ord-orfao",
            valor="10.00",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            payload={"pagamentos": [{"valorPagamento": 10.00}]},
        )
        info = mp_point_bloqueio_info(_req())
        self.assertIsNotNone(info)
        self.assertEqual(info.get("order_id"), "ord-orfao")
        self.assertTrue(info.get("pode_finalizar"))

    def test_outra_sessao_nao_fecha_irmao(self):
        venda = self._venda_dividida()
        p1 = self._pedido(mid="ord-a", valor="23.15", status=PdvMercadoPagoPointOrder.Status.PAID)
        p2 = self._pedido(
            mid="ord-b",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            sessao="outra-sessao",
        )
        p1.status = PdvMercadoPagoPointOrder.Status.FINALIZED
        p1.venda = venda
        p1.save(update_fields=["status", "venda", "atualizado_em"])
        _mp_point_apos_venda_gravada(
            _req(),
            p1,
            venda.pk,
            {"mp_point_order_ids": ["ord-a", "ord-b"]},
            {"order_ids": ["ord-a", "ord-b"]},
        )
        p2.refresh_from_db()
        self.assertEqual(p2.status, PdvMercadoPagoPointOrder.Status.PAID)
        self.assertIsNone(p2.venda_id)

    def test_clique_finalizar_na_sobra_nao_cria_outra_venda(self):
        from produtos.views_mp_point import _api_pdv_mp_point_finalizar_impl

        venda = self._venda_dividida()
        self._pedido(
            mid="ord-debito",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.FINALIZED,
            venda=venda,
            payload={
                "client_request_id": "venda-div-1",
                "mp_point_order_ids": ["ord-debito", "ord-pix"],
            },
        )
        leftover = self._pedido(
            mid="ord-pix",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            payload={"client_request_id": "venda-div-1", "itens": [{"id": "1"}]},
        )
        req = RequestFactory().post(
            "/api/pdv/mp-point/finalizar/",
            data='{"order_id":"ord-pix"}',
            content_type="application/json",
        )
        sess = MagicMock()
        sess.session_key = "sessao-vila-1"
        sess.get.return_value = None
        req.session = sess
        with patch("produtos.views_mp_point._mp_point_configurado", return_value=True), patch(
            "produtos.views_mp_point.navegador_pode_mp_point_automatico", return_value=True
        ), patch(
            "produtos.views_mp_point.mp_point_get_order",
            return_value=(True, 200, {"status": "processed"}),
        ), patch(
            "produtos.views_mp_point._token_da_conta", return_value="tok"
        ), patch(
            "produtos.views_mp_point._conta_do_pedido_local", return_value="vila"
        ), patch(
            "produtos.views_mp_point.obter_conexao_mongo_pdv", return_value=(None, None)
        ):
            resp = _api_pdv_mp_point_finalizar_impl(req)
        self.assertEqual(resp.status_code, 200)
        leftover.refresh_from_db()
        self.assertEqual(leftover.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertEqual(leftover.venda_id, venda.pk)
        self.assertEqual(VendaAgro.objects.count(), 1)
        self.assertEqual(timezone.now().date(), venda.criado_em.date())

    def test_centro_mesma_correcao_fecha_as_duas(self):
        venda = VendaAgro.objects.create(
            cliente_nome="Cliente Centro",
            total=Decimal("46.30"),
            forma_pagamento="Cartão de débito",
            pagamentos_json=[
                {"forma": "Cartão de débito", "valor": 23.15},
                {"forma": "PIX", "valor": 23.15},
            ],
            client_request_id="venda-centro-1",
        )
        p1 = self._pedido(
            mid="ord-centro-debito",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            sessao="sessao-centro-1",
            payload={"client_request_id": "venda-centro-1"},
        )
        p2 = self._pedido(
            mid="ord-centro-pix",
            valor="23.15",
            status=PdvMercadoPagoPointOrder.Status.PAID,
            sessao="sessao-centro-1",
            payload={"client_request_id": "venda-centro-1"},
        )
        p1.status = PdvMercadoPagoPointOrder.Status.FINALIZED
        p1.venda = venda
        p1.save(update_fields=["status", "venda", "atualizado_em"])
        _mp_point_apos_venda_gravada(
            _req("sessao-centro-1"),
            p1,
            venda.pk,
            {
                "client_request_id": "venda-centro-1",
                "pagamentos": [
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-centro-debito"},
                    {"valorPagamento": 23.15, "mpPointOrderId": "ord-centro-pix"},
                ],
            },
            {"order_ids": ["ord-centro-debito", "ord-centro-pix"]},
        )
        p2.refresh_from_db()
        self.assertEqual(p2.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertEqual(p2.venda_id, venda.pk)
        self.assertIsNone(mp_point_bloqueio_info(_req("sessao-centro-1")))

    def test_tres_cobrancas_point_fecham_juntas(self):
        venda = VendaAgro.objects.create(
            cliente_nome="Cliente tres",
            total=Decimal("60.00"),
            forma_pagamento="PIX",
            pagamentos_json=[
                {"forma": "PIX", "valor": 20.00},
                {"forma": "Cartão de débito", "valor": 20.00},
                {"forma": "Cartão de crédito", "valor": 20.00},
            ],
            client_request_id="venda-tres-1",
        )
        p1 = self._pedido(mid="ord-t1", valor="20.00", status=PdvMercadoPagoPointOrder.Status.PAID)
        p2 = self._pedido(mid="ord-t2", valor="20.00", status=PdvMercadoPagoPointOrder.Status.PAID)
        p3 = self._pedido(mid="ord-t3", valor="20.00", status=PdvMercadoPagoPointOrder.Status.PAID)
        p1.status = PdvMercadoPagoPointOrder.Status.FINALIZED
        p1.venda = venda
        p1.save(update_fields=["status", "venda", "atualizado_em"])
        _mp_point_apos_venda_gravada(
            _req(),
            p1,
            venda.pk,
            {"mp_point_order_ids": ["ord-t1", "ord-t2", "ord-t3"]},
            {"order_ids": ["ord-t1", "ord-t2", "ord-t3"]},
        )
        p2.refresh_from_db()
        p3.refresh_from_db()
        self.assertEqual(p2.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertEqual(p3.status, PdvMercadoPagoPointOrder.Status.FINALIZED)
        self.assertIsNone(mp_point_bloqueio_info(_req()))
