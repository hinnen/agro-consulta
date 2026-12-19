"""PDV não lista cadastro inativo — mesma regra do «Somente ativos»."""
from django.core.cache import cache
from django.test import TestCase

from produtos.models import Produto, ProdutoGestaoOverlayAgro


class PdvCatalogoInativoTests(TestCase):
    def test_overlay_inativo_sai_da_busca_e_do_pacote_do_pdv(self):
        from produtos.catalogo_agro import buscar, listar_slim_rows_pdv, queryset_catalogo_ativos

        Produto.objects.create(
            produto_externo_id="gm0059-15",
            codigo_interno="5915",
            codigo_nfe="GM0059-15",
            nome="Ração origens 15kg",
            ativo=True,
            cadastro_inativo=False,
        )
        Produto.objects.create(
            produto_externo_id="gm0059-1",
            codigo_interno="5901",
            codigo_nfe="GM0059-1",
            nome="Gran Plus GM0059-1",
            ativo=True,
            cadastro_inativo=False,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="gm0059-1",
            ativo_exibicao=False,
            codigo_nfe="GM0059-1",
            nome="Gran Plus GM0059-1",
        )

        ids = set(queryset_catalogo_ativos().values_list("produto_externo_id", flat=True))
        self.assertIn("gm0059-15", ids)
        self.assertNotIn("gm0059-1", ids)

        nomes = [r.get("nome") or "" for r in buscar("GM0059", limit=20)]
        self.assertTrue(any("origens" in n.lower() for n in nomes), nomes)
        self.assertFalse(any("Gran Plus" in n for n in nomes), nomes)

        slim_ids = {r.get("id") for r in listar_slim_rows_pdv()}
        self.assertIn("gm0059-15", slim_ids)
        self.assertNotIn("gm0059-1", slim_ids)

        from produtos.views import _mongo_produtos_por_overlay_codigo_busca

        reinjetados = _mongo_produtos_por_overlay_codigo_busca("GM0059", None, None, set())
        nomes_inj = [str(d.get("Nome") or d.get("nome") or "") for d in reinjetados]
        self.assertFalse(any("Gran Plus" in n for n in nomes_inj), nomes_inj)

        com_inativo = _mongo_produtos_por_overlay_codigo_busca(
            "GM0059", None, None, set(), include_inactive=True
        )
        nomes_todos = [str(d.get("Nome") or d.get("nome") or "") for d in com_inativo]
        self.assertTrue(any("Gran Plus" in n for n in nomes_todos), nomes_todos)

    def test_overlay_no_id_erp_tambem_sai(self):
        from produtos.catalogo_agro import queryset_catalogo_ativos

        Produto.objects.create(
            produto_externo_id="canon-gm",
            erp_produto_id="erp-gm0059-10",
            codigo_interno="5910",
            codigo_nfe="GM0059-10",
            nome="Gran Plus 10kg",
            ativo=True,
            cadastro_inativo=False,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="erp-gm0059-10",
            ativo_exibicao=False,
        )
        ids = set(queryset_catalogo_ativos().values_list("produto_externo_id", flat=True))
        self.assertNotIn("canon-gm", ids)

    def test_invalidar_apaga_pacote_slim_atual(self):
        from produtos.catalogo_agro import (
            chave_cache_catalogo_slim_pdv,
            invalidar_cache_catalogo_slim_pdv,
        )

        ck = chave_cache_catalogo_slim_pdv()
        self.assertIn("pdv_catalogo_slim_v9:", ck)
        cache.set(ck, {"produtos": [{"id": "velho"}], "slim": True}, 60)
        invalidar_cache_catalogo_slim_pdv()
        self.assertIsNone(cache.get(ck))

    def test_slim_traz_url_da_foto_do_overlay(self):
        from produtos.catalogo_agro import listar_slim_rows_pdv

        Produto.objects.create(
            produto_externo_id="69f75bfc8731aae9a93fa72a",
            codigo_interno="9503",
            codigo_nfe="GM9503",
            nome="teste",
            ativo=True,
            cadastro_inativo=False,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="69f75bfc8731aae9a93fa72a",
            cadastro_extras={
                "delivery": {
                    "imagem_base64": "aaaa",
                    "imagem_mime": "image/jpeg",
                }
            },
        )
        row = next(
            r
            for r in listar_slim_rows_pdv()
            if r.get("id") == "69f75bfc8731aae9a93fa72a"
        )
        img = str(row.get("imagem") or "")
        self.assertIn("/api/produtos/foto/69f75bfc8731aae9a93fa72a/", img)
        self.assertIn("w=64", img)
        self.assertNotIn("aaaa", img)
