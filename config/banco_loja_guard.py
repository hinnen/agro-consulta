"""Impede abrir o Postgres da loja fora do Render, salvo liberação explícita.

O Render define RENDER=true no build, no site e no cron.
Fora dele, DATABASE_URL da loja só passa com AGRO_PERMITIR_BANCO_LOJA=sim.
"""
from __future__ import annotations

import os
from urllib.parse import urlparse

from django.core.exceptions import ImproperlyConfigured

# Host interno: dpg-d70n26h5pdvs739beahg-a
# Host externo: dpg-d70n26h5pdvs739beahg-a.oregon-postgres.render.com
LOJA_PG_ID = "dpg-d70n26h5pdvs739beahg-a"
LIBERACAO = "AGRO_PERMITIR_BANCO_LOJA"

_MSG = (
    "Recusado: este processo não está no Render e tentou abrir o banco da loja. "
    "Use o banco local. Operação autorizada exige AGRO_PERMITIR_BANCO_LOJA=sim."
)


def _ligado(valor: str | None) -> bool:
    return str(valor or "").strip().lower() in ("1", "true", "yes", "sim", "on")


def no_render() -> bool:
    return _ligado(os.environ.get("RENDER"))


def liberacao_explicita() -> bool:
    return _ligado(os.environ.get(LIBERACAO))


def host_da_url(url: str) -> str:
    bruto = (url or "").strip()
    if not bruto or bruto.startswith("sqlite:"):
        return ""
    try:
        return (urlparse(bruto).hostname or "").strip().lower()
    except Exception:
        return ""


def url_e_banco_da_loja(url: str) -> bool:
    host = host_da_url(url)
    if not host:
        return False
    return host == LOJA_PG_ID or host.startswith(LOJA_PG_ID + ".")


def recusar_banco_loja_fora_do_render(url: str) -> None:
    """Levanta ImproperlyConfigured se a URL é da loja e o processo não pode abri-la."""
    if not url_e_banco_da_loja(url):
        return
    if no_render() or liberacao_explicita():
        return
    raise ImproperlyConfigured(_MSG)
