"""Fila de atualização dos cofrinhos, fora do pedido HTTP do PDV."""
from __future__ import annotations

import logging
import threading
from datetime import timedelta
from typing import Any

from django.db import close_old_connections, connections, transaction
from django.utils import timezone

from produtos.repasse_vila_util import obter_config, resumo_cofrinho_vila

logger = logging.getLogger(__name__)

STATUS_IDLE = "idle"
STATUS_QUEUED = "queued"
STATUS_RUNNING = "running"
STATUS_ERROR = "error"
LOCK_KEY = 917121712
STALE_MIN = 12
_CAMPOS_STATUS = [
    "cofrinhos_status",
    "cofrinhos_pedido_em",
    "cofrinhos_iniciado_em",
    "cofrinhos_atualizado_em",
    "cofrinhos_erro",
    "cofrinho_resumo",
    "cofre_vila_elias_resumo",
]


def _iso(dt) -> str | None:
    if not dt:
        return None
    return timezone.localtime(dt).strftime("%d/%m/%Y %H:%M")


def snapshot_status(cfg=None) -> dict[str, Any]:
    cfg = cfg or obter_config()
    return {
        "ok": True,
        "status": cfg.cofrinhos_status or STATUS_IDLE,
        "pedido_em": _iso(cfg.cofrinhos_pedido_em),
        "iniciado_em": _iso(cfg.cofrinhos_iniciado_em),
        "atualizado_em": _iso(cfg.cofrinhos_atualizado_em),
        "erro": cfg.cofrinhos_erro or "",
        "desatualizado": not bool(cfg.cofrinho_resumo),
        "cofrinho": cfg.cofrinho_resumo or None,
        "cofre_vila_elias": cfg.cofre_vila_elias_resumo or None,
    }


def _stale(cfg) -> bool:
    ini = cfg.cofrinhos_iniciado_em or cfg.cofrinhos_pedido_em
    if not ini:
        return True
    return timezone.now() - ini > timedelta(minutes=STALE_MIN)


def solicitar_atualizacao() -> dict[str, Any]:
    with transaction.atomic():
        cfg = obter_config()
        st = cfg.cofrinhos_status or STATUS_IDLE
        if st in (STATUS_QUEUED, STATUS_RUNNING) and not _stale(cfg):
            out = snapshot_status(cfg)
            out["ja_pedido"] = True
            return out
        cfg.cofrinhos_status = STATUS_QUEUED
        cfg.cofrinhos_pedido_em = timezone.now()
        cfg.cofrinhos_erro = ""
        cfg.save(update_fields=["cofrinhos_status", "cofrinhos_pedido_em", "cofrinhos_erro"])
        out = snapshot_status(cfg)
        out["ja_pedido"] = False
    _despachar()
    return out


def _despachar() -> None:
    t = threading.Thread(target=_rodar_thread, daemon=True, name="agro-cofrinho-calc")
    t.start()


def _rodar_thread() -> None:
    close_old_connections()
    try:
        processar_se_pedido()
    except Exception:
        logger.exception("cálculo cofrinhos")
    finally:
        close_old_connections()


def _try_lock() -> bool:
    conn = connections["default"]
    if conn.vendor != "postgresql":
        return True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", [LOCK_KEY])
        row = cur.fetchone()
    return bool(row and row[0])


def _unlock() -> None:
    conn = connections["default"]
    if conn.vendor != "postgresql":
        return
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", [LOCK_KEY])


def _limitar_consulta() -> None:
    conn = connections["default"]
    if conn.vendor != "postgresql":
        return
    with conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '90s'")
        cur.execute("SET LOCAL lock_timeout = '8s'")


def processar_se_pedido() -> dict[str, Any]:
    if not _try_lock():
        return snapshot_status()
    try:
        with transaction.atomic():
            _limitar_consulta()
            cfg = obter_config()
            if (cfg.cofrinhos_status or STATUS_IDLE) not in (STATUS_QUEUED, STATUS_RUNNING):
                return snapshot_status(cfg)
            if cfg.cofrinhos_status == STATUS_RUNNING and not _stale(cfg):
                return snapshot_status(cfg)
            cfg.cofrinhos_status = STATUS_RUNNING
            cfg.cofrinhos_iniciado_em = timezone.now()
            cfg.cofrinhos_erro = ""
            cfg.save(update_fields=["cofrinhos_status", "cofrinhos_iniciado_em", "cofrinhos_erro"])
            dia = timezone.localdate()
            sal = resumo_cofrinho_vila(dia, limit=10, cofre="salario")
            ve = resumo_cofrinho_vila(dia, limit=10, cofre="vila_elias")
            cfg.cofrinho_resumo = sal
            cfg.cofre_vila_elias_resumo = ve
            cfg.cofrinhos_status = STATUS_IDLE
            cfg.cofrinhos_atualizado_em = timezone.now()
            cfg.cofrinhos_erro = ""
            cfg.save(update_fields=_CAMPOS_STATUS)
            return snapshot_status(cfg)
    except Exception as exc:
        logger.exception("cálculo cofrinhos falhou")
        cfg = obter_config()
        cfg.cofrinhos_status = STATUS_ERROR
        cfg.cofrinhos_erro = str(exc)[:240]
        cfg.save(update_fields=["cofrinhos_status", "cofrinhos_erro"])
        return snapshot_status(cfg)
    finally:
        _unlock()
