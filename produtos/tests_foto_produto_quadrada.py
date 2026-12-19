"""Foto de produto: quadrado contain, sem cortar."""
from __future__ import annotations

import io
from pathlib import Path
from unittest import TestCase

from PIL import Image

from produtos.catalogo_delivery_util import (
    FOTO_PRODUTO_LADO,
    _comprimir_imagem_base64_delivery,
    foto_produto_quadrada,
)

ROOT = Path(__file__).resolve().parents[1]


def _retangulo_png(w=800, h=400, cor=(20, 140, 60)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (w, h), cor).save(buf, format="PNG")
    return buf.getvalue()


class FotoProdutoQuadradaTests(TestCase):
    def test_salvo_1200_sem_cortar(self):
        self.assertEqual(FOTO_PRODUTO_LADO, 1200)
        out, mime = foto_produto_quadrada(_retangulo_png())
        self.assertEqual(mime, "image/jpeg")
        im = Image.open(io.BytesIO(out))
        self.assertEqual(im.size, (1200, 1200))
        # Centro (produto) verde; canto (faixa) branco — não cortou.
        centro = im.getpixel((600, 600))[:3]
        canto = im.getpixel((20, 20))[:3]
        self.assertGreater(centro[1], 100)
        self.assertLess(centro[0], 80)
        self.assertGreater(canto[0], 240)
        self.assertGreater(canto[1], 240)

    def test_compressao_delivery_sempre_quadrado(self):
        import base64

        raw = _retangulo_png(1600, 900)
        b64 = base64.b64encode(raw).decode("ascii")
        out_b64, mime = _comprimir_imagem_base64_delivery(b64, "image/png")
        self.assertIn("jpeg", mime.lower())
        im = Image.open(io.BytesIO(base64.b64decode(out_b64)))
        self.assertEqual(im.size[0], im.size[1])
        self.assertGreaterEqual(im.size[0], 720)

    def test_telas_contain_nao_cover_produto(self):
        pares = [
            ("produtos/templates/produtos/produtos_cadastro_erp.html", ".cadastro-foto-thumb,", "object-fit: contain"),
            ("produtos/templates/produtos/entrada_nota.html", ".nfe-foto-thumb.is-prod", "object-fit: contain"),
            ("produtos/templates/produtos/pdv_wizard.html", ".pdv-racoes-thumb img", "object-fit: contain"),
            ("produtos/templates/produtos/catalogo/_card_produto.html", "p.imagem", "object-contain"),
            ("produtos/static/produtos/js/catalogo_delivery.js", "object-contain bg-white", "object-contain"),
            ("produtos/static/produtos/js/pdv_wizard.js", "w=1200", "w=1200"),
            ("produtos/catalogo_delivery_util.py", "w=1200", "w=1200"),
        ]
        for rel, trecho, precisa in pares:
            txt = (ROOT / rel).read_text(encoding="utf-8")
            self.assertIn(trecho, txt, rel)
            self.assertIn(precisa, txt, rel)
        cad = (ROOT / "produtos/templates/produtos/produtos_cadastro_erp.html").read_text(encoding="utf-8")
        bloco = cad.split(".cadastro-foto-thumb,")[1].split(".cadastro-foto-thumb.is-logo-loja")[0]
        self.assertIn("object-fit: contain", bloco)
        self.assertNotIn("object-fit: cover", bloco)
        nfe = (ROOT / "produtos/templates/produtos/entrada_nota.html").read_text(encoding="utf-8")
        bloco_nfe = nfe.split(".nfe-foto-thumb.is-prod")[1].split(".nfe-grade-itens")[0]
        self.assertIn("object-fit: contain", bloco_nfe)
        self.assertNotIn("object-fit: cover", bloco_nfe)

    def test_slim_url_foto_overlay_sem_base64(self):
        from produtos.catalogo_agro import _url_foto_slim_do_overlay

        u = _url_foto_slim_do_overlay(
            "69f75bfc8731aae9a93fa72a",
            {"delivery": {"imagem_base64": "aaaa", "imagem_mime": "image/jpeg"}},
        )
        self.assertIn("/api/produtos/foto/69f75bfc8731aae9a93fa72a/", u)
        self.assertIn("w=64", u)
        self.assertNotIn("aaaa", u)
        self.assertEqual(_url_foto_slim_do_overlay("x", {}), "")
