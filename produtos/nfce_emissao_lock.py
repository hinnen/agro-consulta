"""Trava comum em Postgres, independente do cache e da transação do chamador."""
from contextlib import contextmanager

from django.db import connection


@contextmanager
def trava_emissao_nfce(venda_id):
    # O fluxo administrativo recusa qualquer outro banco. O modo local
    # legado em SQLite não tem coordenação entre processos.
    if connection.vendor != "postgresql":
        yield True
        return
    # Namespace alto dos advisory locks, com espaço para o BigAutoField.
    key = -((65 << 48) + int(venda_id))
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_try_advisory_lock(%s)", [key])
        adquirido = cursor.fetchone()[0]
    try:
        yield adquirido
    finally:
        if adquirido:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", [key])
