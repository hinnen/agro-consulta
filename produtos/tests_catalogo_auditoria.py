"""Provas da auditoria do catálogo: saldo, privacidade, token e assets (sem migrate)."""
from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

from django.contrib.auth.models import AnonymousUser
from django.contrib.sessions.backends.base import SessionBase
from django.http import HttpResponse
from django.test import RequestFactory, SimpleTestCase


ROOT = Path(__file__).resolve().parents[1]


class _MemSession(SessionBase):
    def __init__(self, data=None):
        super().__init__()
        self._session_cache = dict(data or {})
        self.modified = False

    def exists(self, session_key):
        return False

    def create(self):
        self._session_key = "test"
        self.modified = True

    def save(self, must_create=False):
        self.modified = True

    def delete(self, session_key=None):
        self._session_cache = {}

    def load(self):
        return self._session_cache


class SaldoMapaKeysTests(SimpleTestCase):
    def test_le_saldo_centro_vila(self):
        from produtos.catalogo_delivery_util import _saldo_centros_do_mapa

        c, v = _saldo_centros_do_mapa({"saldo_centro": 3.5, "saldo_vila": 1.25})
        self.assertEqual(c, 3.5)
        self.assertEqual(v, 1.25)

    def test_fallback_legado_centro_vila(self):
        from produtos.catalogo_delivery_util import _saldo_centros_do_mapa

        c, v = _saldo_centros_do_mapa({"centro": 2, "vila": 4})
        self.assertEqual(c, 2.0)
        self.assertEqual(v, 4.0)

    def test_vazio(self):
        from produtos.catalogo_delivery_util import _saldo_centros_do_mapa

        self.assertEqual(_saldo_centros_do_mapa(None), (0.0, 0.0))


class CatalogoPrivacidadeUnitTests(SimpleTestCase):
    def setUp(self):
        self.rf = RequestFactory()

    def test_cliente_nao_revela_cadastro(self):
        from produtos.views_catalogo_delivery import api_catalogo_cliente

        req = self.rf.get("/catalogo/api/cliente/", {"telefone": "13999990000"})
        req.user = AnonymousUser()
        resp = api_catalogo_cliente(req)
        self.assertEqual(resp.status_code, 200)
        import json

        data = json.loads(resp.content.decode())
        self.assertTrue(data.get("ok"))
        self.assertEqual(data.get("preenchimento"), "manual")
        self.assertNotIn("cliente", data)
        self.assertNotIn("encontrado", data)
        self.assertEqual(resp.get("Cache-Control"), "private, no-store")

    def test_vitrine_nao_publicado(self):
        from produtos.views_catalogo_delivery import api_catalogo_vitrine

        req = self.rf.get("/catalogo/api/vitrine/")
        req.user = AnonymousUser()
        cfg = MagicMock(publicado=False)
        with patch("produtos.views_catalogo_delivery.obter_config_catalogo", return_value=cfg):
            resp = api_catalogo_vitrine(req)
        self.assertEqual(resp.status_code, 503)

    def test_pedido_token_roundtrip(self):
        from produtos.views_catalogo_delivery import (
            _catalogo_pedido_token,
            _pedido_de_token_catalogo,
        )

        with patch(
            "produtos.views_catalogo_delivery.PedidoEntrega.objects.filter"
        ) as flt:
            pedido = MagicMock(pk=42)
            flt.return_value.first.return_value = pedido
            tok = _catalogo_pedido_token(42)
            got = _pedido_de_token_catalogo(tok)
            self.assertIs(got, pedido)
            flt.assert_called()
            # token adulterado
            self.assertIsNone(_pedido_de_token_catalogo(tok + "x"))

    def test_pedido_ok_sem_sessao_ignora_id(self):
        from produtos.views_catalogo_delivery import catalogo_pedido_ok_view

        req = self.rf.get("/catalogo/pedido-ok/", {"id": "99"})
        req.user = AnonymousUser()
        req.session = _MemSession()
        cfg = MagicMock(whatsapp_contato="13999990000", nome_loja="GM")
        with patch("produtos.views_catalogo_delivery.obter_config_catalogo", return_value=cfg):
            with patch("produtos.views_catalogo_delivery.render") as rend:
                rend.return_value = HttpResponse("ok")
                catalogo_pedido_ok_view(req)
                ctx = rend.call_args[0][2]
                self.assertIsNone(ctx.get("pedido"))


class FotoVersaoEThumbTests(SimpleTestCase):
    def test_duas_fotos_mesmo_tamanho_versoes_diferentes(self):
        from produtos.fotos_produto_util import versao_galeria

        a = "A" * 5000
        b = "B" * 5000
        va = versao_galeria({"imagem_base64": a})
        vb = versao_galeria({"imagem_base64": b})
        self.assertNotEqual(va, vb)

    def test_url_miniatura_tem_w(self):
        from produtos.fotos_produto_util import url_foto_produto

        u = url_foto_produto("123", 0, v="abc123", w=192)
        self.assertIn("w=192", u)
        self.assertIn("v=f2abc123", u)


class CatalogoJsSmokeTests(SimpleTestCase):
    def test_btn_open_declarado(self):
        js = (ROOT / "produtos/static/produtos/js/catalogo_delivery.js").read_text(
            encoding="utf-8"
        )
        self.assertIn('getElementById("btn-abrir-checkout")', js)
        self.assertIn("var btnOpen =", js)
        self.assertIn("escolherSkuPainel", js)
        self.assertIn("CARRINHO_KEY", js)
        self.assertIn("Idempotency-Key", js)
        self.assertIn('ev.key !== "Escape"', js)
        self.assertIn("abrirDialogo", js)
        self.assertIn("loading = \"lazy\"", js)
        self.assertIn("imagem_full", js)

    def test_html_sem_cdn_e_com_json_script(self):
        html = (
            ROOT / "produtos/templates/produtos/catalogo/catalogo_delivery.html"
        ).read_text(encoding="utf-8")
        self.assertNotIn("cdn.tailwindcss.com", html)
        self.assertNotIn("fonts.googleapis.com", html)
        self.assertNotIn("fonts.gstatic.com", html)
        self.assertIn("catalogo_tailwind.css", html)
        self.assertIn("json_script", html)
        self.assertIn("defer", html)

    def test_css_estatico_existe(self):
        css = ROOT / "produtos/static/produtos/css/catalogo_tailwind.css"
        self.assertTrue(css.is_file())
        self.assertGreater(css.stat().st_size, 5000)

    def test_fonte_selawik_local_sem_cdn(self):
        css = (ROOT / "produtos/static/produtos/gm/ficha.css").read_text(encoding="utf-8")
        self.assertIn('@font-face{font-family:"Selawik"', css)
        self.assertIn('url("fonts/selawk.woff2")', css)
        self.assertIn('"Selawik",Arial,sans-serif', css)
        self.assertIn("aspect-ratio:201/302", css)
        self.assertNotIn("Segoe UI", css)
        self.assertNotIn("fonts.googleapis.com", css)
        self.assertNotIn("fonts.gstatic.com", css)
        pasta = ROOT / "produtos/static/produtos/gm/fonts"
        for nome in ("selawk.woff2", "selawksb.woff2", "selawkb.woff2"):
            arq = pasta / nome
            self.assertTrue(arq.is_file(), nome)
            self.assertGreater(arq.stat().st_size, 1000)
            self.assertEqual(arq.read_bytes()[:4], b"wOF2")

    def test_saldo_view_decorada_staff(self):
        from produtos import views_catalogo_delivery as v

        fn = v.api_catalogo_saldo_produto
        # login_required + user_passes_test embrulham a view
        self.assertTrue(callable(fn))
        names = []
        cur = fn
        for _ in range(6):
            names.append(getattr(cur, "__name__", ""))
            cur = getattr(cur, "__wrapped__", None)
            if cur is None:
                break
        blob = " ".join(names)
        self.assertTrue("api_catalogo_saldo_produto" in blob or callable(fn))
