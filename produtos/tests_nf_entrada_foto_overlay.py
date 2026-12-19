"""Entrada NF: foto_somente no overlay + grade abre modal, não o detalhe velho."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase
from django.urls import reverse

from produtos.views import _api_produtos_gestao_overlay_salvar_core


class NfEntradaFotoContratoTests(SimpleTestCase):
    def test_grade_abre_modal_cadastro_nao_detalhe(self):
        html = (Path(__file__).resolve().parent / "templates/produtos/entrada_nota.html").read_text(
            encoding="utf-8"
        )
        self.assertIn("q.set('abrir'", html)
        self.assertIn("URL_CADASTRO_ERP_LISTA", html)
        self.assertNotIn("produtos_cadastro_erp_produto", html)
        self.assertIn("nfe-foto-overlay", html)
        self.assertIn("foto_somente: true", html)
        self.assertIn("← Voltar para a nota", html)

    def test_cadastro_modal_envia_foto_acao(self):
        html = (
            Path(__file__).resolve().parent
            / "templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
        ).read_text(encoding="utf-8")
        self.assertIn("foto_acao: modalEdit._fotoAcao || 'MANTER'", html)
        self.assertIn("modalEdit._fotoAcao = 'SUBSTITUIR'", html)
        self.assertIn("modalEdit._fotoAcao = 'REMOVER'", html)

    def test_foto_somente_nao_exige_codigo_barras(self):
        rf = RequestFactory()
        req = rf.post(
            reverse("api_produtos_gestao_overlay_salvar"),
            data=json.dumps(
                {
                    "produto_id": "nf-foto-1",
                    "foto_somente": True,
                    "delivery": {
                        "imagem_base64": "aaaa",
                        "imagem_mime": "image/jpeg",
                    },
                }
            ),
            content_type="application/json",
        )
        req.user = SimpleNamespace(is_authenticated=True, pk=1)
        ov = SimpleNamespace(
            cadastro_extras={"delivery": {"ativo": True, "titulo": "manter-titulo", "imagem_base64": "xxxx"}},
            atualizado_em=None,
        )

        def _refresh():
            return None

        ov.refresh_from_db = _refresh
        with patch("produtos.cadastro_busca_codigo_util.canonical_overlay_produto_externo_id", return_value="nf-foto-1"), \
             patch("produtos.agro_codigo_barras_loja_util.validar_codigo_barras_loja_para_salvar") as val_cb, \
             patch("produtos.fotos_produto_util.overlay_get_or_create", return_value=ov), \
             patch("produtos.fotos_produto_util.gravar_slot_foto", return_value=(True, "")), \
             patch("produtos.fotos_produto_util.url_foto_produto", return_value="/api/produtos/foto/nf-foto-1/?i=0&w=192"), \
             patch("produtos.fotos_produto_util.versao_galeria", return_value="abc"), \
             patch("produtos.catalogo_delivery_util.delivery_de_extras", return_value=ov.cadastro_extras["delivery"]), \
             patch("produtos.fotos_produto_util.delivery_com_extras", return_value=ov.cadastro_extras["delivery"]):
            resp = _api_produtos_gestao_overlay_salvar_core(req)
        self.assertEqual(resp.status_code, 200, resp.content[:400])
        data = json.loads(resp.content)
        self.assertTrue(data.get("ok"))
        self.assertIn("/api/produtos/foto/", str((data.get("produto") or {}).get("imagem") or ""))
        val_cb.assert_not_called()
