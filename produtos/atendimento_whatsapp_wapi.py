"""W-API no ensaio. Config vazia = a ponte atual continua.

Rotas usadas (documentação pública, sem QR e sem desconectar):

- Enviar texto: POST https://api.w-api.app/v1/message/send-text?instanceId=
  Authorization: Bearer. Corpo {"phone", "message"}.
  Fonte: curl em https://docs.w-api.app/llms.txt
- Status: GET https://api.w-api.app/v1/instance/status-instance?instanceId=
  Resposta com o campo connected (boolean).
  Fonte: o mesmo llms.txt, grupo /v1/instance. O Postman oficial confirma
  o prefixo /v1/instance/ (qr-code). Este módulo não chama qr-code nem disconnect.

O webhook de mensagem recebida aceita os dois JSON já vistos
(message.received / conversation e webhookReceived / extendedTextMessage)
e também text.message, que é o formato que essa família de API manda de verdade.
"""
from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HOST = "https://api.w-api.app"
ROTA_ENVIAR_TEXTO = "/v1/message/send-text"
ROTA_BOTOES_LOJA = "/v1/message/send-button-list"
ROTA_STATUS = "/v1/instance/status-instance"
ROTA_WEBHOOK_RECEBIDO = "/v1/webhook/update-webhook-received"

_CHAVES_SECRETAS = ("token", "secret", "authorization", "apikey", "api_key", "instanceid", "instance_id")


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
    """Botões de resposta. O texto antigo de 1 e 2 não entra neste corpo.

    A W-API recusa buttonList. O aceite é buttons, com label e buttonText.displayText.
    """
    return {
        "phone": phone,
        "message": message,
        "buttons": [
            {
                "buttonId": "1",
                "label": "Centro",
                "buttonText": {"displayText": "Centro"},
                "type": 1,
            },
            {
                "buttonId": "2",
                "label": "Vila",
                "buttonText": {"displayText": "Vila"},
                "type": 1,
            },
        ],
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


def pedido_registrar_webhook(token: str, instance_id: str, url: str) -> urllib.request.Request:
    return _pedido(
        ROTA_WEBHOOK_RECEBIDO,
        method="PUT",
        token=token,
        instance_id=instance_id,
        body={"value": url},
    )


def url_webhook_publica(url: str) -> bool:
    u = (url or "").strip()
    baixo = u.lower()
    if not baixo.startswith("https://"):
        return False
    if "localhost" in baixo or "127.0.0.1" in baixo:
        return False
    return "/api/atendimento-whatsapp/ensaio/wapi/webhook/" in u


def registrar_webhook_recebido(url: str) -> dict:
    if not ativo():
        return {"ok": False, "usou": False, "erro": "W-API sem config."}
    if not url_webhook_publica(url):
        return {"ok": False, "usou": False, "erro": "URL do webhook não é a pública do ensaio."}
    req = pedido_registrar_webhook(
        _limpo("AGRO_WA_WAPI_TOKEN"),
        _limpo("AGRO_WA_WAPI_INSTANCE_ID"),
        url.strip(),
    )
    codigo, _data = _abrir(req)
    if codigo < 200 or codigo >= 300:
        erro = "W-API não respondeu." if codigo == 0 else f"W-API recusou ({codigo})."
        return {"ok": False, "usou": True, "codigo": codigo, "erro": erro}
    return {"ok": True, "usou": True, "codigo": codigo}


def _pegar(obj, *chaves):
    cur = obj
    for chave in chaves:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(chave)
    return cur


def _texto_de_bloco(msg) -> str:
    if isinstance(msg, str) and msg.strip():
        return msg.strip()
    if not isinstance(msg, dict):
        return ""
    conversa = msg.get("conversation")
    if isinstance(conversa, str) and conversa.strip():
        return conversa.strip()
    ext = msg.get("extendedTextMessage")
    if isinstance(ext, dict) and str(ext.get("text") or "").strip():
        return str(ext.get("text") or "").strip()
    bloco_texto = msg.get("text")
    if isinstance(bloco_texto, dict) and str(bloco_texto.get("message") or "").strip():
        return str(bloco_texto.get("message") or "").strip()
    if isinstance(bloco_texto, str) and bloco_texto.strip():
        return bloco_texto.strip()
    for chave in ("imageMessage", "videoMessage", "documentMessage"):
        bloco = msg.get(chave)
        if isinstance(bloco, dict):
            cap = str(bloco.get("caption") or bloco.get("fileName") or "").strip()
            if cap:
                return cap
    for chave in (
        "buttonsResponseMessage",
        "templateButtonReplyMessage",
        "listResponseMessage",
        "buttonReply",
    ):
        bloco = msg.get(chave)
        if isinstance(bloco, dict):
            for campo in (
                "selectedDisplayText",
                "displayText",
                "title",
                "text",
                "message",
                "selectedButtonId",
                "selectedID",
                "buttonId",
            ):
                val = str(bloco.get(campo) or "").strip()
                if val:
                    return val
    return ""


def _caminhar_texto(obj, profundidade: int = 0) -> str:
    if profundidade > 6:
        return ""
    if isinstance(obj, dict):
        if any(k in obj for k in ("conversation", "extendedTextMessage", "text", "msgContent", "message")):
            achou = _texto_de_bloco(obj)
            if achou:
                return achou
            interno = obj.get("message") if isinstance(obj.get("message"), dict) else None
            if interno is not None:
                achou = _texto_de_bloco(interno)
                if achou:
                    return achou
            conteudo = obj.get("msgContent") if isinstance(obj.get("msgContent"), dict) else None
            if conteudo is not None:
                achou = _texto_de_bloco(conteudo)
                if achou:
                    return achou
        for chave, valor in obj.items():
            if chave in ("quotedMessage", "contextInfo"):
                continue
            achou = _caminhar_texto(valor, profundidade + 1)
            if achou:
                return achou
    elif isinstance(obj, list):
        for item in obj[:8]:
            achou = _caminhar_texto(item, profundidade + 1)
            if achou:
                return achou
    return ""


def _normalizar_jid(valor) -> str:
    s = str(valor or "").strip()
    if "@" not in s:
        return s
    usuario, host = s.split("@", 1)
    usuario = usuario.split(":", 1)[0]
    return f"{usuario}@{host}"


def _fone_de_valor(valor) -> str:
    s = _normalizar_jid(valor)
    if not s:
        return ""
    baixo = s.lower()
    if any(x in baixo for x in ("@g.us", "@broadcast", "@newsletter")):
        return ""
    if "@" in s:
        return telefone_para_wapi(s.split("@", 1)[0], s)
    return telefone_para_wapi(s, "")


def _caminhar_fone(obj, profundidade: int = 0) -> str:
    if profundidade > 6:
        return ""
    if isinstance(obj, dict):
        for chave in ("phone", "remoteJid", "id", "participant"):
            if chave in obj:
                fone = _fone_de_valor(obj.get(chave))
                if fone:
                    return fone
        for chave, valor in obj.items():
            if chave in ("quotedMessage", "contextInfo"):
                continue
            fone = _caminhar_fone(valor, profundidade + 1)
            if fone:
                return fone
    elif isinstance(obj, list):
        for item in obj[:8]:
            fone = _caminhar_fone(item, profundidade + 1)
            if fone:
                return fone
    return ""


def _buscar_texto(data: dict) -> str:
    for caminho in (
        ("data", "message"),
        ("data", "msgContent"),
        ("message",),
        ("msgContent",),
        ("text",),
        ("data", "text"),
    ):
        achou = _texto_de_bloco(_pegar(data, *caminho))
        if achou:
            return achou
    return _caminhar_texto(data)


def _buscar_fone(data: dict) -> str:
    for caminho in (
        ("data", "phone"),
        ("phone",),
        ("data", "sender", "id"),
        ("sender", "id"),
        ("data", "chat", "id"),
        ("chat", "id"),
        ("data", "key", "remoteJid"),
        ("key", "remoteJid"),
        ("from",),
    ):
        fone = _fone_de_valor(_pegar(data, *caminho))
        if fone:
            return fone
    return _caminhar_fone(data)


def _como_bool(valor) -> bool:
    if isinstance(valor, str):
        return valor.strip().lower() in ("1", "true", "sim", "yes")
    return bool(valor)


def _buscar_de_mim(data: dict) -> bool:
    for caminho in (("data", "fromMe"), ("data", "key", "fromMe"), ("key", "fromMe"), ("fromMe",)):
        valor = _pegar(data, *caminho)
        if valor is not None:
            return _como_bool(valor)
    return False


def _buscar_nome(data: dict) -> str:
    for caminho in (
        ("data", "pushName"),
        ("data", "senderName"),
        ("data", "chatName"),
        ("data", "sender", "pushName"),
        ("sender", "pushName"),
        ("pushName",),
        ("senderName",),
        ("chatName",),
    ):
        valor = _pegar(data, *caminho)
        if isinstance(valor, str) and valor.strip():
            return valor.strip()[:120]
    return ""


def _buscar_wa_id(data: dict) -> str:
    for caminho in (
        ("data", "messageId"),
        ("messageId",),
        ("data", "key", "id"),
        ("key", "id"),
        ("id",),
    ):
        valor = _pegar(data, *caminho)
        if isinstance(valor, str) and valor.strip():
            return valor.strip()[:80]
    return ""


def _buscar_ts(data: dict):
    for caminho in (
        ("data", "timestamp"),
        ("data", "messageTimestamp"),
        ("timestamp",),
        ("messageTimestamp",),
        ("momment",),
        ("data", "momment"),
    ):
        valor = _pegar(data, *caminho)
        if valor not in (None, "", 0, "0"):
            return valor
    return None


def _evento(data: dict) -> str:
    for caminho in (("event",), ("type",), ("data", "event"), ("data", "type")):
        valor = _pegar(data, *caminho)
        if isinstance(valor, str) and valor.strip():
            return valor.strip()
    return ""


def _evento_cria_conversa(evento: str) -> bool:
    e = (evento or "").strip().lower()
    if not e:
        return True
    if any(p in e for p in ("message", "received", "webhookreceived", "on-message")):
        return True
    if any(p in e for p in ("connected", "disconnected", "status", "presence", "qr", "ack", "battery", "call")):
        return False
    return True


def _grupo(data: dict, fone_bruto: str = "") -> bool:
    for caminho in (("isGroup",), ("data", "isGroup"), ("isNewsletter",), ("data", "isNewsletter")):
        if _como_bool(_pegar(data, *caminho)):
            return True
    bruto = f"{fone_bruto} {_pegar(data, 'phone') or ''} {_pegar(data, 'data', 'phone') or ''}".lower()
    return any(x in bruto for x in ("@g.us", "@broadcast", "@newsletter"))


def extrair_mensagem_recebida(data: dict) -> dict:
    """Texto e telefone, sem rede. criar=False quando não é conversa de pessoa."""
    if not isinstance(data, dict):
        return {"criar": False, "texto": "", "telefone": ""}
    evento = _evento(data)
    texto = _buscar_texto(data)[:4000]
    telefone = _buscar_fone(data)
    grupo = _grupo(data)
    criar = bool(telefone) and bool(texto) and not grupo and _evento_cria_conversa(evento)
    return {
        "criar": criar,
        "evento": evento[:80],
        "texto": texto,
        "telefone": telefone,
        "nome": _buscar_nome(data),
        "wa_id": _buscar_wa_id(data),
        "de_mim": _buscar_de_mim(data),
        "ts": _buscar_ts(data),
    }


def kwargs_entrada(info: dict) -> dict:
    fone = str(info.get("telefone") or "")
    return {
        "jid": f"{fone}@s.whatsapp.net" if fone else "",
        "texto": str(info.get("texto") or ""),
        "nome": str(info.get("nome") or ""),
        "wa_id": str(info.get("wa_id") or ""),
        "historico": False,
        "de_mim": bool(info.get("de_mim")),
        "ts": info.get("ts"),
        "tipo_midia": "",
        "midia_b64": "",
        "mime": "",
        "nome_arquivo": "",
        "telefone": fone,
        "jid_lid": "",
        "nome_loja": "",
        "reply_wa_id": "",
        "reply_texto": "",
        "buraco": False,
        "buraco_desde": 0,
    }


def redigir_corpo(obj):
    if isinstance(obj, dict):
        saida = {}
        for chave, valor in obj.items():
            baixo = str(chave).lower().replace("-", "").replace("_", "")
            if any(s.replace("_", "") in baixo for s in _CHAVES_SECRETAS):
                saida[chave] = "***"
            else:
                saida[chave] = redigir_corpo(valor)
        return saida
    if isinstance(obj, list):
        return [redigir_corpo(item) for item in obj[:40]]
    if isinstance(obj, str) and len(obj) > 2000:
        return obj[:2000]
    return obj


def gravar_corpo_recebido(data: dict) -> None:
    """Guarda o JSON recebido no PC, sem token e sem id da instância."""
    try:
        base = Path(__file__).resolve().parents[1] / "var" / "wa-teste-wapi"
        base.mkdir(parents=True, exist_ok=True)
        linha = json.dumps(redigir_corpo(data), ensure_ascii=False)
        caminho = base / "recebido.jsonl"
        with caminho.open("a", encoding="utf-8") as arq:
            arq.write(linha + "\n")
        if caminho.stat().st_size > 200_000:
            linhas = caminho.read_text(encoding="utf-8").splitlines()[-20:]
            caminho.write_text("\n".join(linhas) + "\n", encoding="utf-8")
    except Exception:
        return
