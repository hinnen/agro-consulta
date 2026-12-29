"""Busca por palavras-chave quando overlay e Produto usam IDs diferentes."""
from django.test import TestCase

from produtos.medicamento_vet_taxonomia import indice_busca_palavras_chave
from produtos.models import Produto, ProdutoGestaoOverlayAgro


class CadastroBuscaPalavrasOverlayIdTests(TestCase):
    def test_buscar_2_tempo_overlay_no_erp_produto_id(self):
        from produtos.catalogo_agro import buscar

        Produto.objects.create(
            codigo_interno="OLEO2T",
            nome="OLEO CASTROL 2T",
            produto_externo_id="GM-OLEO-2T-TEST",
            erp_produto_id="mongo-overlay-key-2t",
            ativo=True,
            cadastro_inativo=False,
        )
        pk = "oleo, 2 tempo, 2tempo"
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="mongo-overlay-key-2t",
            cadastro_extras={
                "palavras_chave": pk,
                "busca_palavras_agro": indice_busca_palavras_chave(pk),
            },
        )

        for termo in ("2 tempo", "2tempo", "oleo"):
            rows = buscar(termo, limit=20)
            nomes = [r.get("nome") or "" for r in rows]
            self.assertIn(
                "OLEO CASTROL 2T",
                nomes,
                msg=f"termo={termo!r} rows={nomes}",
            )

    def test_codigo_fornecedor_acha_sem_abrir_a_foto(self):
        from produtos.cadastro_busca_codigo_util import overlay_pids_por_codigo_fornecedor
        from produtos.catalogo_agro import buscar

        Produto.objects.create(
            codigo_interno="FORN1",
            nome="Racao codigo fornecedor",
            produto_externo_id="GM-FORN-TEST",
            ativo=True,
            cadastro_inativo=False,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="GM-FORN-TEST",
            cadastro_extras={
                "codigo_fornecedor_manual": ["R0151"],
                "entrada_nfe_c_prods": ["NF7788"],
                "delivery": {"imagem_base64": "abc"},
            },
        )
        self.assertEqual(overlay_pids_por_codigo_fornecedor("R0151"), ["GM-FORN-TEST"])
        self.assertEqual(overlay_pids_por_codigo_fornecedor("nf7788"), ["GM-FORN-TEST"])
        self.assertEqual(overlay_pids_por_codigo_fornecedor("specialdog"), [])
        nomes = [r.get("nome") or "" for r in buscar("R0151", limit=20)]
        self.assertIn("Racao codigo fornecedor", nomes)

    def test_overlay_pids_2tempo_sem_frase_com_espaco(self):
        from produtos.cadastro_busca_codigo_util import overlay_pids_por_palavras_busca

        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="ov-2t-only-compact",
            cadastro_extras={
                "palavras_chave": "oleo, 2tempo",
            },
        )
        pids = overlay_pids_por_palavras_busca("2 tempo", limit=10)
        self.assertIn("ov-2t-only-compact", pids)
        pids2 = overlay_pids_por_palavras_busca("2tempo", limit=10)
        self.assertIn("ov-2t-only-compact", pids2)

    def test_qs_produtos_catalogo_por_ids_externos_erp(self):
        from produtos.cadastro_busca_codigo_util import qs_produtos_catalogo_por_ids_externos
        from produtos.catalogo_agro import queryset_catalogo_ativos

        p = Produto.objects.create(
            codigo_interno="X1",
            nome="Produto alias ERP",
            produto_externo_id="GM-ALIAS-ERP",
            erp_produto_id="erp-only-id",
            ativo=True,
            cadastro_inativo=False,
        )
        qs = queryset_catalogo_ativos()
        found = list(qs_produtos_catalogo_por_ids_externos(qs, ["erp-only-id"]))
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].pk, p.pk)


class OverlayPalavrasIndiceTests(TestCase):
    def setUp(self):
        from produtos import cadastro_busca_codigo_util as u

        u._INDICE_TEXTO_OVERLAY.update(chave=None)
        pk = "racao, specialdog, cachorro adulto"
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="OV-SD",
            descricao="Ração Specialdog Adulto Gold 15kg",
            cadastro_extras={
                "palavras_chave": pk,
                "busca_palavras_agro": indice_busca_palavras_chave(pk),
                "modelo": "Gold Performance",
                "delivery": {"imagem_base64": "x" * 5000},
            },
        )
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="OV-OUTRO", descricao="Areia gato 4kg")

    def test_frase_e_tokens_sem_ler_json_por_citacao(self):
        from produtos.cadastro_busca_codigo_util import overlay_pids_por_palavras_busca

        self.assertEqual(overlay_pids_por_palavras_busca("Ração Specialdog cachorro adulto"), ["OV-SD"])
        self.assertEqual(overlay_pids_por_palavras_busca("specialdog gold"), ["OV-SD"])
        self.assertEqual(overlay_pids_por_palavras_busca("specialdog areia"), [])

    def test_indice_atualiza_quando_overlay_muda(self):
        from produtos.cadastro_busca_codigo_util import overlay_pids_por_modelo, overlay_pids_por_palavras_busca

        self.assertEqual(overlay_pids_por_modelo(["perform"]), ["OV-SD"])
        self.assertEqual(overlay_pids_por_palavras_busca("sanitaria"), [])
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="OV-OUTRO")
        ov.cadastro_extras = {"palavras_chave": "sanitaria"}
        ov.save()
        self.assertEqual(overlay_pids_por_palavras_busca("sanitaria"), ["OV-OUTRO"])
