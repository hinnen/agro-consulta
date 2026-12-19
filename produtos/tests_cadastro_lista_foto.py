"""CAD-LISTA-FOTO — thumbnail na lista do cadastro (sem DB)."""
from __future__ import annotations

from pathlib import Path
from unittest import TestCase

ROOT = Path(__file__).resolve().parents[1]


class CadastroListaFotoTests(TestCase):
    def test_html_coluna_antes_do_nome(self):
        html = (ROOT / "produtos/templates/produtos/produtos_cadastro_erp.html").read_text(
            encoding="utf-8"
        )
        i_foto = html.find('class="cadastro-col-foto')
        i_nome = html.find('data-sort="nome"')
        self.assertGreater(i_foto, 0)
        self.assertGreater(i_nome, i_foto)
        self.assertIn("cadastro_erp_panel.js' %}?v=38", html)
        self.assertIn("img/agro-mais-logo-buscador.png", html)
        self.assertIn("PLACEHOLDER_PRODUTO", html)
        self.assertIn("cadastro-foto-thumb", html)
        self.assertIn("cadastro-foto-slot", html)
        bloco = html.split(".cadastro-foto-thumb,")[1].split(".is-logo-loja")[0]
        self.assertIn("object-fit: contain", bloco)
        self.assertNotIn("object-fit: cover", bloco)
        self.assertIn("width: 4.25rem", html)
        self.assertIn("padding: 0.12rem 0.15rem !important", html)
        self.assertIn('data-col="foto"', html)
        self.assertIn('data-coluna="foto"', html)
        self.assertNotIn("height: 1px", html)

    def test_js_lazy_e_colspan(self):
        js = (ROOT / "produtos/static/produtos/js/cadastro_erp_panel.js").read_text(
            encoding="utf-8"
        )
        self.assertIn("var CADASTRO_LISTA_COLSPAN = 10;", js)
        self.assertIn("function htmlFotoLista", js)
        self.assertIn('loading="lazy"', js)
        self.assertIn("htmlFotoLista(p)", js)
        self.assertIn("w=128", js)
        self.assertIn('data-coluna="foto"', js)
        self.assertIn("PLACEHOLDER_PRODUTO", js)
        self.assertIn("is-logo-loja", js)

    def test_row_recebe_thumb_baixa_res(self):
        src = (ROOT / "produtos/catalogo_delivery_util.py").read_text(encoding="utf-8")
        self.assertIn("row[\"imagem_thumb\"] = url_foto_produto(pid, 0, v=v, w=128)", src)
