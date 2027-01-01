"""Lista local de ruas de Jacupiranga para sugestão no catálogo."""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

_ARQUIVO = Path(__file__).resolve().parent / "data" / "jacupiranga_ruas.json"


@lru_cache(maxsize=1)
def lista_ruas_jacupiranga() -> list[dict]:
    if not _ARQUIVO.is_file():
        return []
    dados = json.loads(_ARQUIVO.read_text(encoding="utf-8"))
    ruas = dados.get("ruas") if isinstance(dados, dict) else dados
    if not isinstance(ruas, list):
        return []
    saida = []
    for item in ruas:
        if not isinstance(item, dict):
            continue
        nome = str(item.get("n") or "").strip()
        if not nome:
            continue
        saida.append({
            "n": nome[:300],
            "b": str(item.get("b") or "").strip()[:120],
            "l": str(item.get("l") or "").strip()[:120],
        })
    return saida
