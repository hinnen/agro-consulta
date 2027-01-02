from datetime import timedelta

from django.test import TestCase
from django.utils import timezone

from estoque.models import AjusteRapidoEstoque, OrigemAjusteEstoque
from produtos.estoque_movimentos_cadastro_util import montar_movimentos_produto
from produtos.models import ItemVendaAgro, Produto, VendaAgro
from produtos.produto_id_alias_util import chave_overlay_canonica, produto_por_id_loja
from produtos.relatorios_vendas_util import _agg_itens_por_produto, mapa_produtos_meta
from produtos.views import _vendas_aplicar_busca


CHAVE = '"PRODUTO ALTERADO COM SUCESSO. Produto GM6079 - Cinta Rocadeira '
CHAVE_63 = CHAVE.rstrip()


class IdsVendaFichaTests(TestCase):
    def test_numero_erp_e_texto_sem_espaco_acham_a_mesma_ficha(self):
        p = Produto.objects.create(
            codigo_interno="GM6079",
            codigo_nfe="GM6079",
            nome="Cinta Rocadeira Dayo",
            produto_externo_id=CHAVE,
            erp_produto_id="6079",
        )
        self.assertEqual(produto_por_id_loja("6079").pk, p.pk)
        self.assertEqual(produto_por_id_loja(CHAVE_63).pk, p.pk)
        self.assertEqual(chave_overlay_canonica("6079"), CHAVE)
        self.assertEqual(chave_overlay_canonica(CHAVE_63), CHAVE)

    def test_relatorio_junta_erp_e_texto_cortado_na_ficha(self):
        Produto.objects.create(
            codigo_interno="GM6072",
            codigo_nfe="GM6072",
            nome="Substrato",
            produto_externo_id='"PRODUTO ALTERADO COM SUCESSO. Produto GM6072 - Substrato Organi',
            erp_produto_id="6072",
        )
        Produto.objects.create(
            codigo_interno="GM6079",
            codigo_nfe="GM6079",
            nome="Cinta",
            produto_externo_id=CHAVE,
            erp_produto_id="6079",
        )
        agora = timezone.now()
        v1 = VendaAgro.objects.create(total=10, deposito="centro")
        v2 = VendaAgro.objects.create(total=10, deposito="centro")
        v3 = VendaAgro.objects.create(total=10, deposito="centro")
        ItemVendaAgro.objects.create(venda=v1, produto_id_externo="6072", codigo="GM6072", quantidade=1, valor_total=10)
        ItemVendaAgro.objects.create(venda=v2, produto_id_externo=CHAVE_63, codigo="GM6079", quantidade=1, valor_total=10)
        ItemVendaAgro.objects.create(
            venda=v3,
            produto_id_externo='"PRODUTO ALTERADO COM SUCESSO. Produto GM6072 - Substrato Organi',
            codigo="GM6072",
            quantidade=2,
            valor_total=20,
        )
        rows = _agg_itens_por_produto(agora - timedelta(days=1), agora + timedelta(days=1))
        por = {r["produto_id_externo"]: r for r in rows}
        chave_72 = '"PRODUTO ALTERADO COM SUCESSO. Produto GM6072 - Substrato Organi'
        self.assertIn(chave_72, por)
        self.assertEqual(por[chave_72]["qtd"], 3)
        self.assertIn(CHAVE, por)
        meta = mapa_produtos_meta([chave_72, CHAVE, "6072", CHAVE_63])
        self.assertEqual(meta[chave_72]["codigo"], "GM6072")
        self.assertEqual(meta["6072"]["codigo"], "GM6072")
        self.assertEqual(meta[CHAVE]["codigo"], "GM6079")
        self.assertEqual(meta[CHAVE_63]["codigo"], "GM6079")

    def test_estoque_acha_baixa_no_texto_cortado(self):
        Produto.objects.create(
            codigo_interno="GM6079",
            codigo_nfe="GM6079",
            nome="Cinta",
            produto_externo_id=CHAVE,
            erp_produto_id="6079",
        )
        AjusteRapidoEstoque.objects.create(
            produto_externo_id=CHAVE_63,
            deposito="centro",
            saldo_informado=1,
            origem=OrigemAjusteEstoque.BAIXA_VENDA_PDV,
            nome_produto="Cinta · Baixa venda #9 Agro (caixa)",
        )
        linhas = montar_movimentos_produto(produto_ids=["6079"], dias=30)["linhas"]
        self.assertTrue(any(ln.get("origem") == OrigemAjusteEstoque.BAIXA_VENDA_PDV for ln in linhas))

    def test_busca_da_lista_segue_o_id_quando_o_codigo_do_item_e_outro(self):
        Produto.objects.create(
            codigo_interno="GM0080-25",
            codigo_nfe="GM0080-25",
            nome="Racao 25kg",
            produto_externo_id="id-racao-25",
        )
        venda = VendaAgro.objects.create(total=50, deposito="centro")
        ItemVendaAgro.objects.create(
            venda=venda,
            produto_id_externo="id-racao-25",
            codigo="0080",
            descricao="Racao 25kg",
            quantidade=1,
            valor_total=50,
        )
        achadas = _vendas_aplicar_busca(VendaAgro.objects.all(), "GM0080-25")
        self.assertEqual(list(achadas.values_list("pk", flat=True)), [venda.pk])
