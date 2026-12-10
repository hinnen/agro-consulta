"""W-API no ensaio. Config vazia = a ponte atual continua.

Rotas usadas (documentação pública, sem QR e sem desconectar):

- Enviar texto: POST https://api.w-api.app/v1/message/send-text?instanceId=
  Authorization: Bearer. Corpo {"phone", "message"}.
  Fonte: curl em https://docs.w-api.app/llms.txt
- Status: GET https://api.w-api.app/v1/instance/status-instance?instanceId=
  Resposta com o campo connected (boolean).
  Fonte: o mesmo llms.txt, grupo /v1/instance. O Postman oficial confirma
  o prefixo /v1/instance/ (qr-code). Este módulo não chama qr-code nem disconnect.

O webhook de mensagem recebida não entra aqui. O llms.txt e o Postman oficial
("Retorno de texto") descrevem JSON diferente. Sem uma forma só, nada é gravado.
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

HOST = "https://api.w-api.app"
ROTA_ENVIAR_TEXTO = "/v1/message/send-text"
ROTA_BOTOES_LOJA = "/v1/message/send-button-list"
ROTA_STATUS = "/v1/instance/status-instance"

FALTA_WEBHOOK = (
    "A documentação pública não fecha o JSON da mensagem recebida. "
    "Nada foi gravado."
)


def _limpo(nome: str) -> str:
    return (os.environ.get(nome) or "").strip()


def config_pronta() -> bool:
    return bool(_limpo("AGRO_WA_WAPI_TOKEN") and _limpo("AGRO_WA_WAPI_INSTANCE_ID"))


def ativo() -> bool:
    """Ligado só no ensaio, com token e instância. URL de webhook não liga o envio.

    `manage.py test` nunca dispara a rede, mesmo se o .env.wa-servidor já tiver a config.
    """
    if os.environ.get("AGRO_WA_TESTE") != "1":
        return False
    if not config_pronta():
        return False
    if any(arg == "test" for arg in sys.argv):
        return False
    return True


def telefone_para_wapi(telefone: str, jid: str = "") -> str:
    j = (jid or "").strip().lower()
    if j.endswith("@g.us"):
        return ""
    digits = re.sub(r"\D", "", telefone or "")
    if not digits and j.endswith("@s.whatsapp.net"):
        digits = re.sub(r"\D", "", j.split("@", 1)[0])
    if len(digits) < 10 or len(digits) > 15:
        return ""
    return digits


def _pedido(caminho: str, *, method: str, token: str, instance_id: str, body: dict | None) -> urllib.request.Request:
    query = urllib.parse.urlencode({"instanceId": instance_id})
    url = f"{HOST}{caminho}?{query}"
    data = None
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    return urllib.request.Request(url, data=data, method=method, headers=headers)


def pedido_enviar_texto(token: str, instance_id: str, phone: str, message: str) -> urllib.request.Request:
    return _pedido(
        ROTA_ENVIAR_TEXTO,
        method="POST",
        token=token,
        instance_id=instance_id,
        body={"phone": phone, "message": message},
    )


def corpo_botoes_loja(phone: str, message: str) -> dict:
    """Botões de resposta. O texto antigo de 1 e 2 não entra neste corpo."""
    return {
        "phone": phone,
        "message": message,
        "buttonList": {
            "buttons": [
                {"id": "1", "label": "Centro"},
                {"id": "2", "label": "Vila"},
            ]
        },
    }


def pedido_botoes_loja(token: str, instance_id: str, phone: str, message: str) -> urllib.request.Request:
    return _pedido(
        ROTA_BOTOES_LOJA,
        method="POST",
        token=token,
        instance_id=instance_id,
        body=corpo_botoes_loja(phone, message),
    )


def enviar_botoes_loja(phone: str, message: str) -> dict:
    if not ativo():
        return {"ok": False, "usou": False, "erro": "W-API sem config."}
    fone = telefone_para_wapi(phone)
    texto = str(message or "").strip()
    if not fone or not texto:
        return {"ok": False, "usou": False, "erro": "Telefone ou texto vazio."}
    req = pedido_botoes_loja(
        _limpo("AGRO_WA_WAPI_TOKEN"),
        _limpo("AGRO_WA_WAPI_INSTANCE_ID"),
        fone,
        texto,
    )
    codigo, data = _abrir(req)
    if codigo < 200 or codigo >= 300:
        erro = "W-API não respondeu." if codigo == 0 else f"W-API recusou ({codigo})."
        return {"ok": False, "usou": True, "erro": erro}
    message_id = str(data.get("messageId") or "")[:80]
    return {"ok": True, "usou": True, "message_id": message_id}


def pedido_status(token: str, instance_id: str) -> urllib.request.Request:
    return _pedido(
        ROTA_STATUS,
        method="GET",
        token=token,
        instance_id=instance_id,
        body=None,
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


def enviar_texto(phone: str, message: str) -> dict:
    if not ativo():
        return {"ok": False, "usou": False, "erro": "W-API sem config."}
    fone = telefone_para_wapi(phone)
    texto = str(message or "").strip()
    if not fone or not texto:
        return {"ok": False, "usou": False, "erro": "Telefone ou texto vazio."}
    req = pedido_enviar_texto(_limpo("AGRO_WA_WAPI_TOKEN"), _limpo("AGRO_WA_WAPI_INSTANCE_ID"), fone, texto)
    codigo, data = _abrir(req)
    if codigo < 200 or codigo >= 300:
        erro = "W-API não respondeu." if codigo == 0 else f"W-API recusou ({codigo})."
        return {"ok": False, "usou": True, "erro": erro}
    message_id = str(data.get("messageId") or "")[:80]
    return {"ok": True, "usou": True, "message_id": message_id}


def consultar_conectado() -> dict:
    if not ativo():
        return {"ok": True, "provedor": "atual"}
    req = pedido_status(_limpo("AGRO_WA_WAPI_TOKEN"), _limpo("AGRO_WA_WAPI_INSTANCE_ID"))
    codigo, data = _abrir(req)
    if codigo < 200 or codigo >= 300:
        erro = "W-API não respondeu." if codigo == 0 else f"W-API recusou ({codigo})."
        return {"ok": False, "provedor": "wapi", "erro": erro}
    if "connected" not in data or not isinstance(data.get("connected"), bool):
        return {
            "ok": False,
            "provedor": "wapi",
            "erro": "Resposta sem o campo connected.",
        }
    return {"ok": True, "provedor": "wapi", "connected": data["connected"]}


def esboco_recebido() -> dict:
    return {"esboco": True, "pronto": False, "falta": FALTA_WEBHOOK}
