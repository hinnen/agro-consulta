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
        # Paisagem: preenche a largura; faixa só em cima/baixo.
        centro = im.getpixel((600, 600))[:3]
        canto = im.getpixel((20, 20))[:3]
        topo_meio = im.getpixel((600, 20))[:3]
        self.assertGreater(centro[1], 100)
        self.assertLess(centro[0], 80)
        self.assertGreater(canto[0], 240)
        self.assertGreater(canto[1], 240)
        self.assertGreater(topo_meio[0], 240)

    def test_leitura_nao_grava_overlay(self):
        src = (ROOT / "produtos/views_fotos_produto.py").read_text(encoding="utf-8")
        bloco = src.split("def produto_foto_bytes")[1].split("def ")[0]
        self.assertIn("Só lê o overlay", bloco)
        self.assertNotIn(".save(", bloco)
        modal = (ROOT / "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html").read_text(
            encoding="utf-8"
        )
        self.assertIn("urlFotoPreviewLeitura", modal)
        self.assertIn("w=1200", modal)
        self.assertIn("_fotoAcao === 'MANTER'", modal)

    def test_foto_alta_inteira_nao_e_cover(self):
        """Topo e base da foto original aparecem — cover cortaria cima/baixo."""
        src = Image.new("RGB", (400, 800), (20, 140, 60))
        for y in range(40):
            for x in range(400):
                src.putpixel((x, y), (0, 0, 220))
                src.putpixel((x, 759 + y), (220, 180, 0))
        buf = io.BytesIO()
        src.save(buf, format="PNG")
        out, _mime = foto_produto_quadrada(buf.getvalue())
        im = Image.open(io.BytesIO(out))
        topo = im.getpixel((600, 8))[:3]
        base = im.getpixel((600, 1192))[:3]
        self.assertGreater(topo[2], 150)
        self.assertLess(topo[1], 80)
        self.assertGreater(base[0], 150)
        self.assertLess(base[2], 80)

    def test_vertical_preenche_altura(self):
        out, _mime = foto_produto_quadrada(_retangulo_png(400, 800, (20, 140, 60)))
        im = Image.open(io.BytesIO(out))
        self.assertEqual(im.size, (1200, 1200))
        # Topo e base no centro = produto; cantos = faixa lateral.
        self.assertGreater(im.getpixel((600, 8))[1], 100)
        self.assertGreater(im.getpixel((600, 1192))[1], 100)
        self.assertGreater(im.getpixel((8, 8))[0], 240)
        self.assertGreater(im.getpixel((8, 600))[0], 240)

    def test_quadrado_antigo_tira_faixa_e_preenche(self):
        """Foto alta colada num 1200 com branco em volta (thumbnail sem upscale)."""
        canvas = Image.new("RGB", (1200, 1200), (255, 255, 255))
        prod = Image.new("RGB", (450, 900), (20, 140, 60))
        canvas.paste(prod, ((1200 - 450) // 2, (1200 - 900) // 2))
        buf = io.BytesIO()
        canvas.save(buf, format="JPEG", quality=92)
        out, _mime = foto_produto_quadrada(buf.getvalue())
        im = Image.open(io.BytesIO(out))
        self.assertGreater(im.getpixel((600, 12))[1], 80)
        self.assertGreater(im.getpixel((600, 1188))[1], 80)
        self.assertGreater(im.getpixel((10, 10))[0], 230)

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
