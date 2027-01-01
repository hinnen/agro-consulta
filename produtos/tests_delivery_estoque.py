"""Delivery: padrão vende sem estoque; a escolha manual desliga por produto."""
from decimal import Decimal
from unittest.mock import patch

from django.test import TestCase

from produtos.catalogo_delivery_util import (
    ErroPedidoCatalogo,
    criar_pedido_catalogo_delivery,
    listar_itens_catalogo,
)
from produtos.lista_delivery_util import gravar_delivery_patch, montar_linha_lista_delivery
from produtos.models import CatalogoDeliveryConfig, Produto, ProdutoGestaoOverlayAgro


def _saldos(mapa):
    def _fn(ids, **kwargs):
        return {str(i): {"saldo_centro": float(mapa.get(str(i), 0)), "saldo_vila": 0.0} for i in ids}
    return _fn


class DeliveryEstoqueTest(TestCase):
    def setUp(self):
        CatalogoDeliveryConfig.objects.update_or_create(pk=1, defaults={"publicado": True})

    def _produto(self, pid, delivery, nome=None):
        nome = nome or pid
        Produto.objects.create(
            produto_externo_id=pid, codigo_interno=pid, codigo_nfe=pid,
            nome=nome, marca="MarcaFicticia", unidade="UN", preco_venda=Decimal("10.00"),
        )
        return ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=pid, nome=nome, marca="MarcaFicticia", unidade="UN",
            codigo_nfe=pid, preco_venda=Decimal("10.00"),
            cadastro_extras={"delivery": delivery},
        )

    def _item(self, pid, saldos):
        with patch("produtos.catalogo_delivery_util.mapa_saldos_operacionais_agro", side_effect=_saldos(saldos)):
            itens = listar_itens_catalogo()
        return next(it for it in itens if it["id"] == pid)

    def _pedido(self, pid):
        return criar_pedido_catalogo_delivery({
            "cliente_nome": "Cliente ficticio",
            "telefone": "13999000001",
            "logradouro": "Rua de teste",
            "numero": "10",
            "bairro": "Água Parada",
            "cidade": "Jacupiranga",
            "uf": "SP",
            "forma_pagamento": "PIX",
            "itens": [{"produto_id": pid, "qtd": 1}],
        })

    def test_padrao_vende_com_saldo_zero_e_negativo(self):
        self._produto("est-zero", {"ativo": True, "titulo": "Zero"})
        self._produto("est-neg", {"ativo": True, "titulo": "Negativo"})
        zero = self._item("est-zero", {"est-zero": 0, "est-neg": -2})
        neg = self._item("est-neg", {"est-zero": 0, "est-neg": -2})
        self.assertFalse(zero["esgotado"])
        self.assertFalse(neg["esgotado"])
        self.assertTrue(zero["permitir_estoque_negativo"])
        with patch("produtos.catalogo_delivery_util.mapa_saldos_operacionais_agro", side_effect=_saldos({"est-zero": 0, "est-neg": -2})):
            self.assertTrue(self._pedido("est-zero"))
            self.assertTrue(self._pedido("est-neg"))

    def test_falso_antigo_nao_e_escolha(self):
        self._produto("est-antigo", {"ativo": True, "permitir_estoque_negativo": False})
        item = self._item("est-antigo", {"est-antigo": 0})
        self.assertFalse(item["esgotado"])
        linha = montar_linha_lista_delivery(
            pid="est-antigo", ov=None, pg=None,
            d={"ativo": True, "permitir_estoque_negativo": False},
            cats={}, saldo_total=0,
        )
        self.assertTrue(linha["vender_sem_estoque"])
        self.assertFalse(linha["esgotado"])

    def test_desligado_manual_esgota_e_recusa_pedido(self):
        self._produto("est-off", {"ativo": True, "vender_sem_estoque": False})
        item = self._item("est-off", {"est-off": -1})
        self.assertTrue(item["esgotado"])
        with patch("produtos.catalogo_delivery_util.mapa_saldos_operacionais_agro", side_effect=_saldos({"est-off": -1})):
            with self.assertRaises(ErroPedidoCatalogo) as ctx:
                self._pedido("est-off")
            self.assertIn("esgotado", str(ctx.exception).lower())

    def test_religado_volta_a_vender(self):
        ov = self._produto("est-volta", {"ativo": True, "vender_sem_estoque": False})
        gravar_delivery_patch("est-volta", config={"vender_sem_estoque": True})
        ov.refresh_from_db()
        self.assertTrue(ov.cadastro_extras["delivery"]["vender_sem_estoque"])
        item = self._item("est-volta", {"est-volta": 0})
        self.assertFalse(item["esgotado"])

    def test_card_dois_tamanhos_vale_por_tamanho(self):
        self._produto("est-pai", {
            "ativo": True,
            "embalagens": [{"produto_id": "est-filho", "rotulo": "1 kg"}],
        }, nome="Pai")
        self._produto("est-filho", {"ativo": True, "vender_sem_estoque": False}, nome="Filho")
        item = self._item("est-pai", {"est-pai": 0, "est-filho": 0})
        por_id = {e["id"]: e for e in item["embalagens"]}
        self.assertFalse(por_id["est-pai"]["esgotado"])
        self.assertTrue(por_id["est-filho"]["esgotado"])
        self.assertFalse(item["esgotado"])

    def test_salvar_outra_coisa_nao_muda_a_escolha(self):
        ov = self._produto("est-salvo", {"ativo": True, "titulo": "Antes", "vender_sem_estoque": False})
        gravar_delivery_patch("est-salvo", config={"titulo": "Depois"})
        ov.refresh_from_db()
        d = ov.cadastro_extras["delivery"]
        self.assertEqual(d["titulo"], "Depois")
        self.assertFalse(d["vender_sem_estoque"])
