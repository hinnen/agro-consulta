"""CA bundle SEFAZ — Root YR (Let's Encrypt) + ICP-Brasil."""

from __future__ import annotations

import socket
from pathlib import Path

import requests
from cryptography import x509
from cryptography.hazmat.backends import default_backend
from django.test import SimpleTestCase

from produtos import sefaz_ssl_util
from produtos.sefaz_ssl_util import sefaz_ca_bundle_path, sefaz_requests_verify

_CERTS = Path(__file__).resolve().parent / "certs" / "icpbrasil"
_AN_HOST = "www.nfe.fazenda.gov.br"
_AN_URL = f"https://{_AN_HOST}/NFeRecepcaoEvento4/NFeRecepcaoEvento4.asmx"


def _an_host_reachable() -> bool:
    try:
        with socket.create_connection((_AN_HOST, 443), timeout=8):
            return True
    except OSError:
        return False


class SefazSslBundleTests(SimpleTestCase):
    def setUp(self):
        sefaz_ssl_util.sefaz_ca_bundle_path.cache_clear()

    def tearDown(self):
        sefaz_ssl_util.sefaz_ca_bundle_path.cache_clear()

    def test_extras_pem_presentes_e_root_yr_valido(self):
        for name in sefaz_ssl_util._EXTRA_PEM_FILES:
            path = _CERTS / name
            self.assertTrue(path.is_file(), f"faltando {path}")

        root = x509.load_pem_x509_certificate(
            (_CERTS / "ISRG-Root-YR.pem").read_bytes(),
            default_backend(),
        )
        self.assertIn("Root YR", root.subject.rfc4514_string())
        self.assertIn("ISRG Root X1", root.issuer.rfc4514_string())

    def test_bundle_inclui_root_yr(self):
        path = sefaz_ca_bundle_path()
        text = Path(path).read_text(encoding="ascii")
        self.assertIn("BEGIN CERTIFICATE", text)
        yr = (_CERTS / "ISRG-Root-YR.pem").read_text(encoding="ascii")
        body = yr.split("BEGIN CERTIFICATE-----", 1)[1].split("-----END", 1)[0]
        self.assertIn(body.strip()[:64], text)

    def test_ambiente_nacional_tls_aceita_bundle(self):
        """403/405 sem mTLS = TLS ok; CERTIFICATE_VERIFY_FAILED = regressão."""
        if not _an_host_reachable():
            self.skipTest("rede indisponível — skip prova live Ambiente Nacional")
        try:
            response = requests.get(
                _AN_URL,
                verify=sefaz_requests_verify(),
                timeout=30,
            )
        except requests.exceptions.SSLError as exc:
            self.fail(f"TLS ainda falha no Ambiente Nacional: {exc}")
        self.assertGreater(response.status_code, 0)
        self.assertLess(response.status_code, 500)
