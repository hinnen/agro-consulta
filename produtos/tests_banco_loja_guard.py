"""Bloqueio do banco da loja fora do Render. Não conecta no banco da loja."""
import os
from unittest.mock import patch

from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase

from config.banco_loja_guard import (
    recusar_banco_loja_fora_do_render,
    url_e_banco_da_loja,
)

_INTERNO = "postgres://u:p@dpg-d70n26h5pdvs739beahg-a:5432/agro_db_o9rr"
_EXTERNO = (
    "postgres://u:p@dpg-d70n26h5pdvs739beahg-a.oregon-postgres.render.com:5432/agro_db_o9rr"
)
_LOCAL = "postgres://u:p@127.0.0.1:5433/agro_local"


class BancoLojaGuardTests(SimpleTestCase):
    def test_reconhece_host_interno_e_externo(self):
        self.assertTrue(url_e_banco_da_loja(_INTERNO))
        self.assertTrue(url_e_banco_da_loja(_EXTERNO))
        self.assertFalse(url_e_banco_da_loja(_LOCAL))
        self.assertFalse(url_e_banco_da_loja("sqlite:////tmp/db.sqlite3"))

    def test_fora_do_render_recusa_loja_sem_conectar(self):
        env = {"RENDER": "", "AGRO_PERMITIR_BANCO_LOJA": ""}
        with patch.dict(os.environ, env, clear=False):
            with self.assertRaises(ImproperlyConfigured) as ctx:
                recusar_banco_loja_fora_do_render(_EXTERNO)
            self.assertIn("banco da loja", str(ctx.exception))
            with self.assertRaises(ImproperlyConfigured):
                recusar_banco_loja_fora_do_render(_INTERNO)

    def test_render_aceita_loja(self):
        with patch.dict(os.environ, {"RENDER": "true", "AGRO_PERMITIR_BANCO_LOJA": ""}, clear=False):
            recusar_banco_loja_fora_do_render(_INTERNO)
            recusar_banco_loja_fora_do_render(_EXTERNO)

    def test_banco_local_aceito_fora_do_render(self):
        with patch.dict(os.environ, {"RENDER": "", "AGRO_PERMITIR_BANCO_LOJA": ""}, clear=False):
            recusar_banco_loja_fora_do_render(_LOCAL)

    def test_liberacao_explicita_aceita_loja(self):
        env = {"RENDER": "", "AGRO_PERMITIR_BANCO_LOJA": "sim"}
        with patch.dict(os.environ, env, clear=False):
            recusar_banco_loja_fora_do_render(_EXTERNO)
