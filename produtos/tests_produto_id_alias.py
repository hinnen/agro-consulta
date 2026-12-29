"""ID ERP acha o mesmo cadastro, sem criar overlay novo e sem mexer em venda."""
from django.core.management import call_command
from django.test import TestCase, override_settings
from io import StringIO

from produtos.lista_delivery_util import obter_overlay_para_patch
from produtos.models import ItemVendaAgro, Produto, ProdutoGestaoOverlayAgro, VendaAgro
from produtos.produto_id_alias_util import chave_overlay_canonica, produtos_e_overlays_por_ids


PARAMS_GESTAO = {"compras": "1", "contexto": "cadastro"}
CHAVE_QUEBRADA = '"PRODUTO ALTERADO COM SUCESSO. Produto GM6070 - Luck Cat'


class ProdutoIdAliasTests(TestCase):
    def setUp(self):
        self.produto = Produto.objects.create(
            codigo_interno="0110",
            codigo_nfe="GM0110-1",
            nome="Luck Cat 1kg",
            produto_externo_id=CHAVE_QUEBRADA,
            erp_produto_id="6070",
            codigo_barras="0110",
        )
        self.overlay = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=CHAVE_QUEBRADA,
            nome="Luck Cat 1kg",
            codigo_nfe="GM0110-1",
            cadastro_extras={"codigos_barras_opcionais": ["7891111111111"], "foto": "x" * 50},
        )

    def test_id_erp_aponta_para_a_chave_ja_gravada(self):
        self.assertEqual(chave_overlay_canonica("6070"), CHAVE_QUEBRADA)
        produtos, overlays = produtos_e_overlays_por_ids(["6070"])
        self.assertEqual(produtos["6070"].pk, self.produto.pk)
        self.assertEqual(overlays["6070"].pk, self.overlay.pk)

    def test_patch_pelo_id_erp_nao_cria_segundo_overlay(self):
        ov = obter_overlay_para_patch("6070")
        self.assertEqual(ov.pk, self.overlay.pk)
        self.assertEqual(ProdutoGestaoOverlayAgro.objects.filter(codigo_nfe="GM0110-1").count(), 1)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="6070").exists())

    def test_comando_sem_aplicar_nao_troca_id_nem_venda(self):
        venda = VendaAgro.objects.create()
        ItemVendaAgro.objects.create(venda=venda, produto_id_externo=CHAVE_QUEBRADA, descricao="Luck")
        out = StringIO()
        call_command("corrigir_id_mensagem_erp", stdout=out)
        self.produto.refresh_from_db()
        self.assertEqual(self.produto.produto_externo_id, CHAVE_QUEBRADA)
        self.assertEqual(ItemVendaAgro.objects.get().produto_id_externo, CHAVE_QUEBRADA)
        self.assertIn("só lista", out.getvalue())

    def test_comando_aplicar_atualiza_venda_sem_apagar(self):
        venda = VendaAgro.objects.create()
        ItemVendaAgro.objects.create(venda=venda, produto_id_externo=CHAVE_QUEBRADA, descricao="Luck")
        call_command("corrigir_id_mensagem_erp", aplicar=True, stdout=StringIO())
        self.produto.refresh_from_db()
        self.overlay.refresh_from_db()
        item = ItemVendaAgro.objects.get()
        self.assertEqual(self.produto.produto_externo_id, "6070")
        self.assertEqual(self.overlay.produto_externo_id, "6070")
        self.assertEqual(item.produto_id_externo, "6070")
        self.assertEqual(ItemVendaAgro.objects.count(), 1)

    @override_settings(AGRO_FONTE_CATALOGO="agro_pg")
    def test_busca_mostra_custo_unidade_e_chave_da_janela(self):
        """GM0110-1: a lista da Gestão não pode mostrar 0,00 e «-» com 82 / KG na ficha."""
        from django.contrib.auth import get_user_model
        from django.core.cache import cache

        from produtos.catalogo_agro import listar_slim_rows_pdv

        self.produto.custo = 82
        self.produto.unidade = "KG"
        self.produto.save()
        self.overlay.cadastro_extras = {"preco_custo_overlay": 82}
        self.overlay.save()
        cache.clear()
        self.client.force_login(get_user_model().objects.create_user("busca", password="x"))

        def linha(**params):
            r = self.client.get("/api/buscar/", {"q": "GM0110", **params}, HTTP_HOST="127.0.0.1")
            return next(p for p in r.json()["produtos"] if p["codigo_nfe"] == "GM0110-1")

        gestao = linha(**PARAMS_GESTAO)
        self.assertEqual(gestao["preco_custo"], 82)
        self.assertEqual(gestao["unidade"], "KG")
        self.assertEqual(gestao["nome"], "Luck Cat 1kg")

        pdv = linha(wizard="1")
        local = next(r for r in listar_slim_rows_pdv() if r["codigo_nfe"] == "GM0110-1")
        self.assertEqual(pdv["id_gravado"], local["id"])
        self.assertEqual(pdv["nome"], local["nome"])
        self.assertEqual(pdv["unidade"], "", "pacote fechado não pode passar a perguntar o valor em R$")

        # Overlay solto no ID ERP não vale mais que o da chave gravada.
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="6070", nome="Solto")
        cache.clear()
        self.assertEqual(linha(**PARAMS_GESTAO)["preco_custo"], 82)

    def test_lote_de_ids_consulta_uma_vez_com_a_mesma_regra(self):
        from django.db import connection
        from django.test.utils import CaptureQueriesContext

        from produtos.produto_id_alias_util import memo_ids_loja, preparar_ids_loja

        Produto.objects.create(codigo_interno="D1", nome="Dup 1", produto_externo_id="X1", erp_produto_id="dup")
        Produto.objects.create(codigo_interno="D2", nome="Dup 2", produto_externo_id="X2", erp_produto_id="dup")
        esperado = {s: chave_overlay_canonica(s) for s in ("6070", "dup", "X1", "nada")}
        with memo_ids_loja():
            preparar_ids_loja(list(esperado))
            with CaptureQueriesContext(connection) as c:
                obtido = {s: chave_overlay_canonica(s) for s in esperado}
        self.assertEqual(obtido, esperado)
        self.assertEqual(len(c.captured_queries), 0)
