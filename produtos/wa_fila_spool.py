"""Fila em disco para o webhook da Z-API. O Django pode cair; esta pasta fica."""
from __future__ import annotations

import base64
import json
import os
import time
import urllib.request
import uuid
from pathlib import Path

_TETO_AUDIO = 8_000_000


def pasta() -> Path:
    bruto = (os.environ.get("AGRO_WA_FILA_DIR") or "").strip()
    if bruto:
        caminho = Path(bruto)
    else:
        caminho = Path(__file__).resolve().parents[1] / "var" / "wa-fila"
    caminho.mkdir(parents=True, exist_ok=True)
    return caminho


def _urls_audio(corpo: dict) -> list[str]:
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    contents = msg.get("contents") if isinstance(msg, dict) and isinstance(msg.get("contents"), list) else []
    urls = []
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        tipo = str(bloco.get("type") or "").lower()
        if "audio" not in tipo and "ptt" not in tipo and not bloco.get("audio"):
            continue
        for chave in ("url", "fileUrl", "file_url", "mediaUrl", "media_url", "audioUrl", "link"):
            valor = bloco.get(chave)
            if isinstance(valor, str) and valor.startswith("http") and valor not in urls:
                urls.append(valor)
    return urls


def baixar_audio(url: str) -> tuple[str, str]:
    if not url or not str(url).startswith("http"):
        return "", ""
    try:
        req = urllib.request.Request(str(url), headers={"User-Agent": "agro-wa-fila"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            dados = resp.read(_TETO_AUDIO + 1)
            mime = str(resp.headers.get("Content-Type") or "audio/ogg").split(";")[0].strip()
    except Exception:
        return "", ""
    if not dados or len(dados) > _TETO_AUDIO:
        return "", ""
    return base64.b64encode(dados).decode("ascii"), mime[:80]


def guardar(corpo: dict) -> str:
    if not isinstance(corpo, dict):
        raise ValueError("pacote")
    ident = uuid.uuid4().hex
    audio_b64 = ""
    audio_mime = ""
    for url in _urls_audio(corpo):
        audio_b64, audio_mime = baixar_audio(url)
        if audio_b64:
            break
    pacote = {
        "id": ident,
        "recebido": time.time(),
        "corpo": corpo,
        "audio_b64": audio_b64,
        "audio_mime": audio_mime,
    }
    destino = pasta() / f"{int(pacote['recebido'] * 1000)}_{ident}.json"
    tmp = destino.with_suffix(".tmp")
    tmp.write_text(json.dumps(pacote, ensure_ascii=False), encoding="utf-8")
    tmp.replace(destino)
    return ident


def listar(limite: int = 30) -> list[dict]:
    saida = []
    for arq in sorted(pasta().glob("*.json"))[: max(1, limite)]:
        try:
            data = json.loads(arq.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(data, dict) and data.get("id"):
            data["_arquivo"] = arq.name
            saida.append(data)
    return saida


def apagar(ident: str) -> None:
    alvo = str(ident or "").strip()
    if not alvo:
        return
    for arq in pasta().glob("*.json"):
        try:
            data = json.loads(arq.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(data, dict) and str(data.get("id") or "") == alvo:
            arq.unlink(missing_ok=True)
            return
