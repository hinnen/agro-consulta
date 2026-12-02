"""
CA bundle para HTTPS com webservices SEFAZ (NFe/NFC-e, distDFe).

Histórico:
- SEFAZ/SP e partes do AN usavam ICP-Brasil (ex.: AC SOLUTI SSL EV G4),
  fora do Mozilla/certifi → mantemos cadeia v10 em disco.
- Ambiente Nacional (`www.nfe.fazenda.gov.br`) passou a Let's Encrypt YR2
  (out/2026), que encadeia em **Root YR** (ISRG) e depois ISRG Root X1.
  O servidor envia só folha+YR2; sem Root YR no trust store o Python falha
  com CERTIFICATE_VERIFY_FAILED / unable to get local issuer certificate.
"""

from __future__ import annotations

import os
import tempfile
from functools import lru_cache
from pathlib import Path

import certifi

_CERTS_DIR = Path(__file__).resolve().parent / "certs" / "icpbrasil"
# Extras além do Mozilla/certifi (ICP + intermediário Let's Encrypt Root YR).
_EXTRA_PEM_FILES = (
    "AC-SOLUTI-SSL-EV-G4.pem",
    "ICP-Brasilv10.pem",
    "ISRG-Root-YR.pem",
)


@lru_cache(maxsize=1)
def sefaz_ca_bundle_path() -> str:
    extra_pem = ""
    for name in _EXTRA_PEM_FILES:
        path = _CERTS_DIR / name
        if not path.is_file():
            raise FileNotFoundError(f"Certificado CA SEFAZ ausente: {path}")
        extra_pem += path.read_text(encoding="ascii")
        if not extra_pem.endswith("\n"):
            extra_pem += "\n"

    fd, out_path = tempfile.mkstemp(prefix="agro_sefaz_ca_", suffix=".pem")
    try:
        os.write(fd, (certifi.contents() + extra_pem).encode("ascii"))
    finally:
        os.close(fd)
    return out_path


def sefaz_requests_verify() -> str | bool:
    """Valor para ``requests``/``verify=`` nas chamadas à SEFAZ."""
    return sefaz_ca_bundle_path()
