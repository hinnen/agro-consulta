"""Soma granel/pacote no saco nos relatórios de venda.

O vínculo atual do cadastro vale para vendas antigas.
Quantidade do filho vira fração de saco (kg do filho / kg do saco).
No saco, a quantidade somada arredonda: até ,4 desce; de ,5 sobe.
"""
from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from produtos.compras_familia_folha_util import indice_filhos_custo_familia


def arredondar_saco(qtd: float | Decimal | int | str) -> int:
    """9,4 → 9. 9,5 → 10."""
    try:
        q = Decimal(str(qtd))
    except Exception:
        return 0
    # Tira ruído de float (9,499999) antes de decidir ,4 / ,5.
    q = q.quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
    return int(q.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _info_filho(filhos: dict[str, dict[str, Any]], pid: str) -> dict[str, Any] | None:
    info = filhos.get(pid)
    if info:
        return info
    if pid.isdigit():
        return filhos.get(str(int(pid)))
    return None


def somar_composicao_nas_vendas(
    agg: list[dict],
    *,
    filhos_map: dict[str, dict[str, Any]] | None = None,
) -> list[dict]:
    """
    Tira a linha do granel/pacote e soma no saco.
    qtd_saco = só o que vendeu no cadastro do saco.
    qtd = saco + composição, já em saco e arredondado.
    qtd_custo = a mesma soma, sem arredondar (custo e ticket).
    """
    filhos = filhos_map if filhos_map is not None else indice_filhos_custo_familia()
    juntos: dict[str, dict[str, Any]] = {}

    def _slot(pid: str) -> dict[str, Any]:
        return juntos.setdefault(
            pid,
            {
                "produto_id_externo": pid,
                "qtd_saco": 0.0,
                "qtd_exata": 0.0,
                "valor": 0.0,
                "familia": False,
            },
        )

    for raw in agg or []:
        pid = str(raw.get("produto_id_externo") or "").strip()
        if not pid:
            continue
        try:
            qtd = float(raw.get("qtd") or 0)
            valor = float(raw.get("valor") or 0)
        except (TypeError, ValueError):
            continue
        if qtd <= 0 and valor <= 0:
            continue
        info = _info_filho(filhos, pid) if filhos else None
        if info and float(info.get("fator") or 0) > 0 and str(info.get("pai_id") or "").strip():
            pai = str(info.get("pai_id")).strip()
            fator = float(info["fator"])
            dest = _slot(pai)
            dest["familia"] = True
            dest["qtd_exata"] += qtd * fator
            dest["valor"] += valor
            continue
        dest = _slot(pid)
        dest["qtd_saco"] += qtd
        dest["qtd_exata"] += qtd
        dest["valor"] += valor

    out: list[dict] = []
    for dest in juntos.values():
        if dest["familia"]:
            dest["qtd"] = float(arredondar_saco(dest["qtd_exata"]))
        else:
            dest["qtd"] = float(dest["qtd_exata"])
            dest["qtd_saco"] = float(dest["qtd_exata"])
        dest["qtd_custo"] = float(dest["qtd_exata"])
        if dest["qtd_exata"] <= 0 and dest["valor"] <= 0:
            continue
        out.append(dest)
    return out
