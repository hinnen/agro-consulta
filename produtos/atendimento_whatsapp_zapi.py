"""Z-API Omni para a loja. A W-API pessoal do ensaio não entra aqui.

Config no ambiente, fora do GitHub:
- ZAPI_OMNI_CHANNEL: id do canal na URL
- ZAPI_OMNI_SECRET: chave do painel de segurança (Bearer). Se vazia, usa ZAPI_OMNI_KEYS.

Rotas (documentação pública Omni, sem QR e sem desconectar):

- Texto: POST https://api.omni.z-api.io/v1/channels/{channelId}/send-text
  Authorization: Bearer. Corpo recipient.identifier + content.type TEXT.
- Botões: POST .../send-button-list
  O mesmo corpo, content.type INTERACTIVE_BUTTON, attachments id e title.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

HOST = "https://api.omni.z-api.io"
ROTA_TEXTO = "/send-text"
ROTA_BOTOES = "/send-button-list"


def _limpo(nome: str) -> str:
    return (os.environ.get(nome) or "").strip()


def _canal() -> str:
    return _limpo("ZAPI_OMNI_CHANNEL")


def _segredo() -> str:
    return _limpo("ZAPI_OMNI_SECRET") or _limpo("ZAPI_OMNI_KEYS")


def config_pronta() -> bool:
    return bool(_canal() and _segredo())


def ativo() -> bool:
    """Ligado na loja quando o canal e a chave existem. O ensaio com W-API não usa isto.

    `manage.py test` não chama a rede.
    """
    if not config_pronta():
        return False
    if any(arg == "test" for arg in sys.argv):
        return False
    return True


def _url(caminho: str, canal: str) -> str:
    canal_q = urllib.parse.quote(canal, safe="")
    return f"{HOST}/v1/channels/{canal_q}{caminho}"


def corpo_texto(phone: str, message: str) -> dict:
    return {
        "recipient": {"identifier": phone},
        "content": {"type": "TEXT", "body": {"message": message}},
    }


def corpo_botoes_loja(phone: str, message: str) -> dict:
    return {
        "recipient": {"identifier": phone},
        "content": {
            "type": "INTERACTIVE_BUTTON",
            "body": {"message": message},
            "attachments": [
                {"id": "1", "title": "Centro"},
                {"id": "2", "title": "Vila"},
            ],
        },
    }


def pedido(caminho: str, segredo: str, canal: str, body: dict) -> urllib.request.Request:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    return urllib.request.Request(
        _url(caminho, canal),
        data=data,
        method="POST",
        headers={
            "Authorization": f"Bearer {segredo}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
    )


def _ler_json(raw: bytes) -> dict:
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _abrir(req: urllib.request.Request) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            codigo = int(getattr(resp, "status", 0) or 0)
            bruto = resp.read(8000)
    except urllib.error.HTTPError as exc:
        return int(exc.code or 0), {}
    except Exception:
        return 0, {}
    return codigo, _ler_json(bruto)


def _enviar(caminho: str, body: dict) -> dict:
    if not ativo():
        return {"ok": False, "usou": False, "erro": "Z-API sem config."}
    req = pedido(caminho, _segredo(), _canal(), body)
    codigo, data = _abrir(req)
    if codigo < 200 or codigo >= 300:
        erro = "Z-API não respondeu." if codigo == 0 else f"Z-API recusou ({codigo})."
        return {"ok": False, "usou": True, "erro": erro}
    message_id = str(data.get("messageId") or "")[:80]
    return {"ok": True, "usou": True, "message_id": message_id}


def enviar_texto(phone: str, message: str) -> dict:
    from produtos.atendimento_whatsapp_wapi import telefone_para_wapi

    if not ativo():
        return {"ok": False, "usou": False, "erro": "Z-API sem config."}
    fone = telefone_para_wapi(phone)
    texto = str(message or "").strip()
    if not fone or not texto:
        return {"ok": False, "usou": False, "erro": "Telefone ou texto vazio."}
    return _enviar(ROTA_TEXTO, corpo_texto(fone, texto))


def enviar_botoes_loja(phone: str, message: str) -> dict:
    from produtos.atendimento_whatsapp_wapi import telefone_para_wapi

    if not ativo():
        return {"ok": False, "usou": False, "erro": "Z-API sem config."}
    fone = telefone_para_wapi(phone)
    texto = str(message or "").strip()
    if not fone or not texto:
        return {"ok": False, "usou": False, "erro": "Telefone ou texto vazio."}
    return _enviar(ROTA_BOTOES, corpo_botoes_loja(fone, texto))
