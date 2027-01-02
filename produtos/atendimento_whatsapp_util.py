"""Atendimento WhatsApp — roteamento Centro/Vila + fila da ponte QR."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import subprocess
import tempfile
import threading
import time as _tempo
import unicodedata
import uuid
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, time, timedelta, timezone as dt_timezone
from pathlib import Path

from django.conf import settings
from django.core.files.base import ContentFile
from django.db import IntegrityError, transaction
from django.db.models import Q
from django.http import HttpRequest
from django.utils import timezone

from produtos.atendimento_whatsapp_fila import contar_fila, iniciar_espera, pagina_fila
from produtos.atendimento_whatsapp_tempo import RelogioAtendimento
from produtos.models import (
    ClienteAgro,
    WhatsAppAgendaContatoAgro,
    WhatsAppConversaAgro,
    WhatsAppFigurinhaAgro,
    WhatsAppMensagemAgro,
    WhatsAppPonteEstadoAgro,
    WhatsAppPontePedidoAgro,
    WhatsAppStatusAgro,
)

MAX_NOVOS_DIA = 20
MAX_HIST_MSGS = 40
MAX_MIDIA_BYTES = 6_000_000
MAX_SAIDA_MIDIA_BYTES = 3_000_000
# Z-API não publica teto próprio: o doc de send-image manda o limite de imagem do WhatsApp, 5 MB.
MAX_IMAGEM_ZAPI_BYTES = 5 * 1024 * 1024
DIAS_HISTORICO = 7
STATUS_HORAS = 24
# Msg com ts mais velho que isso não dispara bot (anti-replay no reconnect).
BOT_AO_VIVO_SEG = 5 * 60

CHAVE_PONTE = "default"
TEXTO_MAX = 4000
PREVIEW_MAX = 160
HEARTBEAT_OK_SEG = 45

MSG_MENU = (
    "Olá! Você quer falar com qual loja?\n\n"
    "1 — Centro (Jacupiranga)\n"
    "2 — Vila Elias\n\n"
    "Responda *1* ou *2*.\n\n"
    "Para ver o fiado em aberto, escreva *fiado*."
)
MSG_PEDIR_DE_NOVO = "Responda *1* para o Centro ou *2* para a Vila Elias. Para o fiado, escreva *fiado*."
# Legenda dos botões. O texto de 1 e 2 acima continua para quando o botão não sai.
MSG_BOTOES_LOJA = (
    "Você quer falar com qual loja?\n\n"
    "Para ver o fiado em aberto, escreva *fiado*."
)


def texto_botoes_loja(cfg: dict | None) -> str:
    """Legenda dos botões. Campo vazio no Ajustes usa o texto de hoje."""
    custom = str((cfg or {}).get("msg_botoes_loja") or "").strip()
    return custom or MSG_BOTOES_LOJA


MSG_OK_CENTRO = "Certo! Você está falando com a loja do *Centro*. Em breve alguém atende por aqui."
MSG_OK_VILA = "Certo! Você está falando com a loja da *Vila Elias*. Em breve alguém atende por aqui."


def token_ponte() -> str:
    return (getattr(settings, "AGRO_WA_BRIDGE_TOKEN", "") or "").strip()


def token_ponte_ok(request: HttpRequest) -> bool:
    esperado = token_ponte()
    if not esperado:
        return False
    recebido = (
        (request.headers.get("X-Agro-Wa-Token") or "")
        or (request.GET.get("token") or "")
        or ""
    ).strip()
    if not recebido:
        return False
    return hmac.compare_digest(recebido.encode("utf-8"), esperado.encode("utf-8"))


def evo_cfg() -> tuple[str, str, str, str]:
    url = (getattr(settings, "AGRO_WA_EVO_URL", "") or "").strip().rstrip("/")
    inst = (getattr(settings, "AGRO_WA_EVO_INSTANCE", "") or "").strip()
    key = (getattr(settings, "AGRO_WA_EVO_KEY", "") or "").strip()
    numero = (getattr(settings, "AGRO_WA_EVO_NUMERO", "") or "").strip()
    return url, inst, key, numero


def evo_ativo() -> bool:
    url, inst, key, _numero = evo_cfg()
    return bool(url and inst and key)


def _evo_post(caminho: str, payload: dict) -> dict:
    url, _inst, key, _numero = evo_cfg()
    req = urllib.request.Request(
        url + caminho,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "apikey": key},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        corpo = resp.read().decode("utf-8", errors="replace")
    if not corpo:
        return {}
    data = json.loads(corpo)
    return data if isinstance(data, dict) else {}


def _texto_mensagem_evo(msg: dict) -> tuple[str, str, str]:
    if not isinstance(msg, dict):
        return "", "", ""
    if msg.get("conversation"):
        return str(msg.get("conversation") or ""), "", ""
    ext = msg.get("extendedTextMessage") or {}
    if isinstance(ext, dict) and ext.get("text"):
        return str(ext.get("text") or ""), "", ""
    if msg.get("imageMessage"):
        im = msg.get("imageMessage") or {}
        return str((im or {}).get("caption") or "[imagem]"), "image", str((im or {}).get("mimetype") or "image/jpeg")
    if msg.get("audioMessage"):
        return "[áudio]", "audio", "audio/ogg"
    if msg.get("videoMessage"):
        vm = msg.get("videoMessage") or {}
        return str((vm or {}).get("caption") or "[vídeo]"), "video", str((vm or {}).get("mimetype") or "video/mp4")
    if msg.get("documentMessage"):
        dm = msg.get("documentMessage") or {}
        return str((dm or {}).get("fileName") or "[arquivo]"), "document", str((dm or {}).get("mimetype") or "")
    if msg.get("stickerMessage"):
        return "[figurinha]", "sticker", "image/webp"
    return "", "", ""


def _midia_evolution(key: dict, msg: dict) -> str:
    """Pede o arquivo na Evolution. Sem isso o áudio grava vazio e toca 0:00."""
    if not evo_ativo() or not isinstance(key, dict) or not key.get("id"):
        return ""
    _url, inst, _key, _numero = evo_cfg()
    try:
        resp = _evo_post(
            f"/chat/getBase64FromMediaMessage/{inst}",
            {"message": {"key": key, "message": msg or {}}, "convertToMp4": False},
        )
    except Exception:
        return ""
    return str((resp or {}).get("base64") or "")


def entradas_de_evolution(corpo: dict) -> list[dict]:
    """Traduz o webhook da Evolution para o formato que o painel já grava."""
    if not isinstance(corpo, dict):
        return []
    evento = str(corpo.get("event") or "").lower()
    if evento and "messages" not in evento:
        return []
    _url, inst, _key, _numero = evo_cfg()
    nome_inst = str(corpo.get("instance") or "")
    if inst and nome_inst and nome_inst != inst:
        return []
    bruto = corpo.get("data")
    itens = bruto if isinstance(bruto, list) else [bruto]
    saida = []
    for item in itens:
        if not isinstance(item, dict):
            continue
        key = item.get("key") if isinstance(item.get("key"), dict) else {}
        jid = str(key.get("remoteJid") or "")
        if not jid or "@g.us" in jid or "status@" in jid or "@broadcast" in jid:
            continue
        msg = item.get("message") if isinstance(item.get("message"), dict) else {}
        texto, tipo, mime = _texto_mensagem_evo(msg)
        b64 = str(item.get("base64") or msg.get("base64") or "")
        if not b64 and tipo in ("image", "audio", "video", "document", "sticker"):
            b64 = _midia_evolution(key, msg)
        if not texto and not b64:
            continue
        saida.append(
            {
                "jid": jid,
                "texto": texto,
                "nome": str(item.get("pushName") or ""),
                "wa_id": str(key.get("id") or ""),
                "de_mim": bool(key.get("fromMe")),
                "ts": item.get("messageTimestamp"),
                "tipo_midia": tipo,
                "midia_b64": b64,
                "mime": mime,
                "telefone": jid.split("@")[0].split(":")[0] if jid.endswith("@s.whatsapp.net") else "",
                "jid_lid": jid if jid.endswith("@lid") else "",
            }
        )
    return saida


def _agendar_envio_evolution(m: WhatsAppMensagemAgro) -> None:
    espera = 0.0
    if m.liberar_envio_em and m.liberar_envio_em > timezone.now():
        espera = (m.liberar_envio_em - timezone.now()).total_seconds()
    # A ponte antiga não pega esta fila enquanto a Evolution envia.
    longe = timezone.now() + timedelta(days=1)
    WhatsAppMensagemAgro.objects.filter(pk=m.pk, pendente_envio=True).update(liberar_envio_em=longe)

    def _ir() -> None:
        timer = threading.Timer(max(0.2, espera), _enviar_evolution_id, args=(int(m.pk),))
        timer.daemon = True
        timer.start()

    transaction.on_commit(_ir)


def _enviar_evolution_id(mensagem_id: int) -> None:
    from django.db import close_old_connections

    close_old_connections()
    try:
        m = WhatsAppMensagemAgro.objects.select_related("conversa").get(pk=int(mensagem_id))
    except WhatsAppMensagemAgro.DoesNotExist:
        return
    if not m.pendente_envio or m.apagada:
        return
    try:
        wa_id = _enviar_evolution_mensagem(m)
    except Exception as exc:
        marcar_enviadas([m.pk], erro=str(exc)[:180])
        return
    marcar_enviadas([m.pk], wa_id=wa_id)
    close_old_connections()


def _enviar_evolution_mensagem(m: WhatsAppMensagemAgro) -> str:
    _url, inst, _key, _numero = evo_cfg()
    destino = _jid_envio(m.conversa)
    numero = destino.split("@")[0].split(":")[0] if destino.endswith("@s.whatsapp.net") else destino
    tipo = (m.tipo_midia or "").strip().lower()
    if tipo in ("image", "audio", "video", "document", "sticker") and getattr(m, "arquivo", None):
        m.arquivo.open("rb")
        try:
            raw = m.arquivo.read()
        finally:
            m.arquivo.close()
        mediatype = {"image": "image", "audio": "audio", "video": "video", "sticker": "image"}.get(tipo, "document")
        resp = _evo_post(
            f"/message/sendMedia/{inst}",
            {
                "number": numero,
                "mediatype": mediatype,
                "mimetype": _mime_saida(m) or "application/octet-stream",
                "caption": "" if (m.texto or "") in ("[imagem]", "[áudio]", "[vídeo]", "[arquivo]", "[figurinha]") else (m.texto or ""),
                "media": base64.b64encode(raw).decode("ascii"),
                "fileName": "arquivo",
            },
        )
    else:
        resp = _evo_post(f"/message/sendText/{inst}", {"number": numero, "text": m.texto or ""})
    key = resp.get("key") if isinstance(resp.get("key"), dict) else {}
    return str(key.get("id") or resp.get("messageId") or "")


def zapi_cfg() -> tuple[str, str, str, str, str]:
    url = (getattr(settings, "AGRO_WA_ZAPI_URL", "") or "").strip().rstrip("/")
    canal = (
        getattr(settings, "AGRO_WA_ZAPI_CHANNEL", "")
        or os.environ.get("ZAPI_OMNI_CHANNEL")
        or ""
    ).strip()
    secret = (
        getattr(settings, "AGRO_WA_ZAPI_SECRET", "")
        or os.environ.get("ZAPI_OMNI_SECRET")
        or os.environ.get("ZAPI_OMNI_KEYS")
        or ""
    ).strip()
    numero = (getattr(settings, "AGRO_WA_ZAPI_NUMERO", "") or "").strip()
    token = (
        (getattr(settings, "AGRO_WA_ZAPI_TOKEN", "") or "")
        or os.environ.get("ZAPI_OMNI_TOKEN")
        or os.environ.get("AGRO_WA_ZAPI_INSTANCE_TOKEN")
        or ""
    ).strip()
    return url, canal, secret, numero, token


def zapi_ativo() -> bool:
    url, canal, secret, _numero, token = zapi_cfg()
    return bool(url and canal and secret and token)


def ensaio_whatsapp_local() -> bool:
    return os.environ.get("AGRO_WA_TESTE") == "1"


# Hosts exatos do ensaio (não usar startswith — evita forjar Host e pular PIN da loja).
_ENSAIO_HOSTS_EXATOS = frozenset({"wa-teste.zapsistvale.online"})
_ENSAIO_LOOPBACK = frozenset({"127.0.0.1", "localhost", "::1"})


def modo_ensaio_whatsapp(request=None) -> bool:
    """Ensaio Zap (AGRO_WA_TESTE / wa-teste.zapsistvale.online / :8011 local)."""
    if ensaio_whatsapp_local():
        return True
    if request is not None:
        # Host cru (get_host() pode estourar DisallowedHost).
        host = str((getattr(request, "META", {}) or {}).get("HTTP_HOST") or "").lower()
        host_sem_porta = host.split(":", 1)[0]
        if host_sem_porta in _ENSAIO_HOSTS_EXATOS:
            return True
        # Porta 8011 só em loopback — não aceita evil.com:8011.
        if host.endswith(":8011") and host_sem_porta in _ENSAIO_LOOPBACK:
            return True
    return False


def sincronizar_operador_ensaio(request) -> str:
    """No ensaio: grava nome do login se faltar. NÃO renova TTL (PIN curto pra testar)."""
    if not modo_ensaio_whatsapp(request):
        return ""
    user = getattr(request, "user", None)
    if user is None or not getattr(user, "is_authenticated", False):
        return ""
    from produtos.caixa_util import rotulo_usuario_django

    rot = (rotulo_usuario_django(user) or "").strip()
    if not rot:
        return ""
    sess = request.session
    if not str(sess.get("pdv_operador_nome") or "").strip():
        sess["pdv_operador_nome"] = rot[:120]
        try:
            sess["pdv_operador_user_id"] = int(user.pk)
        except (TypeError, ValueError, AttributeError):
            sess.pop("pdv_operador_user_id", None)
        try:
            sess.modified = True
        except Exception:
            pass
    # Não chama marcar_operador_pdv_fresco — senão o TTL de 15s nunca vence no ensaio.
    return rot[:120]


def zapi_modo_servico() -> bool:
    """Z-API Omni na loja; no ensaio local a ponte Baileys manda e mostra status."""
    return zapi_ativo() and not ensaio_whatsapp_local()


def _zapi_post(caminho: str, payload: dict) -> dict:
    url, _canal, secret, _numero, _token = zapi_cfg()
    req = urllib.request.Request(
        url + caminho,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + secret,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        corpo = resp.read().decode("utf-8", errors="replace")
    if not corpo:
        return {}
    data = json.loads(corpo)
    return data if isinstance(data, dict) else {}


def _texto_escolha_botao(bloco: dict) -> str:
    """Toque em Centro ou Vila. O id 1 ou 2 vale; se não vier, o nome do botão."""
    if not isinstance(bloco, dict):
        return ""
    botao = bloco.get("button") if isinstance(bloco.get("button"), dict) else {}
    resposta = bloco.get("buttonReply") if isinstance(bloco.get("buttonReply"), dict) else {}
    if not resposta and isinstance(bloco.get("buttonsResponseMessage"), dict):
        resposta = bloco["buttonsResponseMessage"]
    for candidato in (
        botao.get("id"),
        resposta.get("buttonId"),
        resposta.get("id"),
        bloco.get("buttonId"),
        bloco.get("selectedId"),
        botao.get("title"),
        botao.get("text"),
        resposta.get("message"),
        resposta.get("title"),
        bloco.get("title"),
    ):
        escolhido = str(candidato or "").strip()
        if escolhido:
            return escolhido[:80]
    return ""


def corpo_botoes_loja(phone: str, message: str) -> dict:
    return {
        "recipient": {"identifier": phone},
        "content": {
            "type": "INTERACTIVE_BUTTON",
            "body": {"message": message},
            "attachments": [
                {"id": "1", "title": "Centro"},
                {"id": "2", "title": "Vila Elias"},
            ],
        },
    }


def _tipo_chave_pix_zapi(chave: str) -> str:
    bruto = str(chave or "").strip()
    if "@" in bruto:
        return "EMAIL"
    dig = re.sub(r"\D+", "", bruto)
    if len(dig) == 11:
        return "CPF"
    if len(dig) == 14:
        return "CNPJ"
    if bruto.startswith("+") or 10 <= len(dig) <= 13:
        return "PHONE"
    return "EVP"


def enviar_botao_pix_zapi(phone: str, chave: str, *, titulo_botao: str = "Copiar chave Pix") -> dict:
    """Botão Pix nativo Z-API Omni (mesma família do menu Centro/Vila)."""
    if not zapi_ativo():
        return {"ok": False, "usou": False, "erro": "Z-API sem config."}
    bruto = str(phone or "").strip()
    if bruto.endswith("@lid"):
        destino = bruto
    else:
        fone = _telefone_zapi(bruto)
        destino = fone
    pix_key = str(chave or "").strip().replace("\u200b", "")
    if not destino or not pix_key:
        return {"ok": False, "usou": False, "erro": "Telefone ou chave Pix vazios."}
    _url, canal, secret, _numero, token = zapi_cfg()
    if not token:
        return {"ok": False, "usou": False, "erro": "canal sem token"}
    corpo = {
        "phone": destino,
        "pixKey": pix_key,
        "type": _tipo_chave_pix_zapi(pix_key),
        "merchantName": (titulo_botao or "Copiar chave Pix")[:32],
    }
    req = urllib.request.Request(
        f"https://zapi.omni.z-api.io/channels/{canal}/token/{token}/send-button-pix",
        data=json.dumps(corpo).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + secret,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        detalhe = exc.read().decode("utf-8", errors="replace")[:180]
        return {"ok": False, "usou": True, "erro": detalhe or f"Z-API recusou ({int(exc.code or 0)})."}
    except Exception:
        return {"ok": False, "usou": True, "erro": "Z-API não respondeu."}
    data = json.loads(raw) if raw else {}
    if not isinstance(data, dict):
        data = {}
    message_id = str(
        data.get("messageId")
        or data.get("id")
        or data.get("message_id")
        or data.get("zaapId")
        or ""
    )[:80]
    if data.get("error") or data.get("errors"):
        det = str(data.get("error") or data.get("errors"))[:180]
        return {"ok": False, "usou": True, "erro": det or "Z-API recusou Pix."}
    return {"ok": True, "usou": True, "message_id": message_id}


def enviar_botoes_loja(phone: str, message: str) -> dict:
    """Menu Centro/Vila pela Z-API Omni. Recusa não manda por outro caminho."""
    if not zapi_ativo():
        return {"ok": False, "usou": False, "erro": "Z-API sem config."}
    fone = _telefone_zapi(phone)
    texto = str(message or "").strip()
    if not fone or not texto:
        return {"ok": False, "usou": False, "erro": "Telefone ou texto vazio."}
    _url, canal, _secret, _numero, _token = zapi_cfg()
    caminho = "/v1/channels/" + urllib.parse.quote(canal, safe="") + "/send-button-list"
    try:
        data = _zapi_post(caminho, corpo_botoes_loja(fone, texto))
    except urllib.error.HTTPError as exc:
        return {"ok": False, "usou": True, "erro": f"Z-API recusou ({int(exc.code or 0)})."}
    except Exception:
        return {"ok": False, "usou": True, "erro": "Z-API não respondeu."}
    message_id = str((data or {}).get("messageId") or (data or {}).get("id") or "")[:80]
    return {"ok": True, "usou": True, "message_id": message_id}


def _telefone_zapi(valor: str) -> str:
    digitos = "".join(c for c in str(valor or "") if c.isdigit())
    if len(digitos) < 10 or len(digitos) > 15:
        return ""
    return digitos


def _id_citacao_zapi(valor) -> str:
    return str(valor or "").strip()[:80]


def _baixar_https_bytes(url: str) -> bytes:
    endereco = str(url or "").strip()
    if not endereco.startswith("https://"):
        return b""
    resto = endereco[8:].split("/", 1)[0]
    if not resto or resto.startswith(":"):
        return b""
    try:
        req = urllib.request.Request(endereco, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=25) as resp:
            bruto = resp.read(MAX_MIDIA_BYTES + 1)
        if bruto and len(bruto) <= MAX_MIDIA_BYTES:
            return bruto
    except Exception:
        return b""
    return b""


def _url_https(valor) -> str:
    texto = str(valor or "").strip()
    if texto.startswith("https://"):
        return texto
    return ""


def _midia_status_citado(bloco: dict) -> tuple[str, str, str, str]:
    """Endereço, mime, tipo e legenda da prévia de status. Vídeo usa a miniatura."""
    if not isinstance(bloco, dict):
        return "", "", "", ""
    imagem = bloco.get("statusImage") if isinstance(bloco.get("statusImage"), dict) else None
    if imagem:
        url = _url_https(imagem.get("imageUrl")) or _url_https(imagem.get("thumbnailUrl"))
        return (
            url,
            str(imagem.get("mimeType") or "image/jpeg")[:80],
            "image",
            str(imagem.get("caption") or "").strip(),
        )
    figurinha = bloco.get("statusSticker") if isinstance(bloco.get("statusSticker"), dict) else None
    if figurinha:
        url = _url_https(
            figurinha.get("stickerUrl")
            or figurinha.get("imageUrl")
            or figurinha.get("thumbnailUrl")
        )
        return (
            url,
            str(figurinha.get("mimeType") or "image/webp")[:80],
            "sticker",
            "",
        )
    video = bloco.get("statusVideo") if isinstance(bloco.get("statusVideo"), dict) else None
    if video:
        url = _url_https(video.get("thumbnailUrl") or video.get("jpegThumbnail"))
        return (
            url,
            "image/jpeg",
            "image",
            str(video.get("caption") or "").strip(),
        )
    return "", "", "", ""


def _id_citacao_no_bloco(bloco: dict) -> str:
    if not isinstance(bloco, dict):
        return ""
    return _id_citacao_zapi(
        bloco.get("message_id_reply")
        or bloco.get("messageIdReply")
        or bloco.get("integration_id_reply")
        or bloco.get("integrationIdReply")
        or ""
    )


def citacao_de_zapi(corpo: dict) -> dict:
    """Citação do webhook da loja. Omni manda o id no conteúdo; o formato clássico manda referenceMessageId."""
    vazio = {
        "reply_wa_id": "",
        "reply_texto": "",
        "reply_de_status": False,
        "reply_url": "",
        "reply_mime": "",
        "reply_tipo_midia": "",
    }
    if not isinstance(corpo, dict):
        return vazio
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return vazio
    reply_id = ""
    for lista in (
        msg.get("contents") if isinstance(msg.get("contents"), list) else [],
        msg.get("attachments") if isinstance(msg.get("attachments"), list) else [],
    ):
        for bloco in lista:
            if not isinstance(bloco, dict):
                continue
            reply_id = _id_citacao_no_bloco(bloco)
            if reply_id:
                break
        if reply_id:
            break
    if not reply_id:
        reply_id = _id_citacao_zapi(
            msg.get("referenceMessageId")
            or corpo.get("referenceMessageId")
            or msg.get("message_id_reply")
            or ""
        )
    de_status = bool(msg.get("isStatusReply") or corpo.get("isStatusReply"))
    url, mime, tipo, legenda = _midia_status_citado(msg)
    if not url and not de_status:
        url2, mime2, tipo2, legenda2 = _midia_status_citado(corpo)
        if url2 or mime2 or tipo2 or legenda2:
            url, mime, tipo, legenda = url2, mime2, tipo2, legenda2
    if url or legenda or msg.get("statusImage") or msg.get("statusVideo") or msg.get("statusSticker") or corpo.get("statusImage") or corpo.get("statusVideo") or corpo.get("statusSticker"):
        de_status = True
    if msg.get("statusAudio") or corpo.get("statusAudio"):
        de_status = True
    texto = ""
    if de_status:
        if tipo == "sticker":
            texto = "Status · [figurinha]"
        elif tipo == "image" and url:
            texto = ("Status · " + legenda) if legenda else "Status · [imagem]"
        elif legenda:
            texto = "Status · " + legenda
        else:
            texto = "Status"
    return {
        "reply_wa_id": reply_id,
        "reply_texto": texto[:200],
        "reply_de_status": de_status,
        "reply_url": url,
        "reply_mime": mime,
        "reply_tipo_midia": tipo,
    }


def _rotulo_mensagem_citada(alvo: WhatsAppMensagemAgro) -> str:
    tipo = str(getattr(alvo, "tipo_midia", "") or "").strip()
    texto = str(getattr(alvo, "texto", "") or "").strip()
    if tipo == "sticker":
        return "[figurinha]"
    if tipo == "image":
        return (texto or "[imagem]")[:200]
    if tipo == "video":
        return (texto or "[vídeo]")[:200]
    if tipo == "audio":
        return "[áudio]"
    if tipo == "document":
        return (texto or "[arquivo]")[:200]
    return (texto or "Mensagem")[:200]


def completar_texto_citacao(conv, reply_wa_id: str, reply_texto: str, reply_de_status: bool) -> tuple[str, str, bool]:
    """A Z-API manda o id citado. O texto da bolha sai da mensagem já gravada."""
    wid = _id_citacao_zapi(reply_wa_id)
    texto = str(reply_texto or "").strip()[:200]
    de_status = bool(reply_de_status)
    if not wid:
        return "", texto, de_status
    alvo = None
    if conv is not None:
        alvo = (
            WhatsAppMensagemAgro.objects.filter(conversa=conv, wa_id=wid)
            .exclude(tipo_midia="reaction")
            .first()
        )
    if alvo is not None:
        if str(getattr(alvo, "tipo_midia", "") or "") == "sticker":
            texto = "[figurinha]"
        elif not texto or texto in ("Mensagem", "Status"):
            texto = _rotulo_mensagem_citada(alvo)
        return wid, texto[:200], False
    if WhatsAppStatusAgro.objects.filter(wa_id=wid).exists():
        de_status = True
    if de_status:
        if not texto:
            texto = "Status"
        elif not texto.lower().startswith("status"):
            texto = ("Status · " + texto)[:200]
        return wid, texto[:200], True
    if not texto:
        texto = "Mensagem"
    return wid, texto[:200], False


def entradas_de_zapi(corpo: dict) -> list[dict]:
    """Traduz o webhook da Z-API Omni. Status e grupo não viram conversa."""
    if not isinstance(corpo, dict):
        return []
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return []
    meta = msg.get("metadata") if isinstance(msg.get("metadata"), dict) else {}
    contents = msg.get("contents") if isinstance(msg.get("contents"), list) else []
    tipos_status = {"MessageStatusCallback", "DeliveryCallback", "ErrorCallback"}
    texto = ""
    jid_lid = ""
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        if str(bloco.get("type") or "") in tipos_status:
            continue
        info = bloco.get("internal_information") if isinstance(bloco.get("internal_information"), dict) else {}
        if info.get("group_id"):
            return []
        lid = str(info.get("chat_lid") or "").strip()
        if lid.endswith("@lid"):
            jid_lid = lid
        for chave in ("message", "text", "caption", "body"):
            valor = bloco.get(chave)
            if isinstance(valor, dict):
                valor = valor.get("message") or valor.get("text") or ""
            if str(valor or "").strip():
                texto = str(valor).strip()
                break
        if not texto:
            texto = _texto_escolha_botao(bloco)
        if texto:
            break
    if not texto:
        bruto_txt = msg.get("text") if msg.get("text") is not None else msg.get("body")
        if isinstance(bruto_txt, dict):
            texto = str(bruto_txt.get("message") or bruto_txt.get("text") or "")
        else:
            texto = str(bruto_txt or "")
    texto = str(texto or "").strip()
    if not texto:
        texto = _texto_escolha_botao(msg)
    tipo_midia = ""
    mime = ""
    midia_b64 = ""
    anexos = msg.get("attachments") if isinstance(msg.get("attachments"), list) else []
    mapa_tipo = {
        "AUDIO": "audio",
        "IMAGE": "image",
        "VIDEO": "video",
        "DOCUMENT": "document",
        "STICKER": "sticker",
    }
    for anexo in anexos:
        if not isinstance(anexo, dict):
            continue
        info = anexo.get("internal_information") if isinstance(anexo.get("internal_information"), dict) else {}
        if info.get("group_id"):
            return []
        lid = str(info.get("chat_lid") or "").strip()
        if lid.endswith("@lid"):
            jid_lid = lid
        classe = str(anexo.get("type") or "").upper()
        if classe not in mapa_tipo or tipo_midia:
            continue
        tipo_midia = mapa_tipo[classe]
        mime = str(anexo.get("mime_type") or "")[:80]
        if not texto and tipo_midia == "image":
            texto = str(anexo.get("caption") or "").strip()
        url_midia = str(anexo.get("url") or "")
        if url_midia.startswith("https://"):
            try:
                req_midia = urllib.request.Request(url_midia, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req_midia, timeout=25) as resp:
                    bruto_midia = resp.read(MAX_MIDIA_BYTES + 1)
                if bruto_midia and len(bruto_midia) <= MAX_MIDIA_BYTES:
                    midia_b64 = base64.b64encode(bruto_midia).decode("ascii")
            except Exception:
                midia_b64 = ""
    midia_url = ""
    if not tipo_midia:
        midia_url, mime_url, tipo_url = _midia_anexo_zapi(contents)
        if tipo_url:
            tipo_midia = tipo_url
            mime = mime_url
            if not texto and tipo_midia == "audio":
                texto = "[áudio]"
    if reacoes_de_zapi(corpo) or reacao_citada_de_zapi(corpo):
        return []
    cit = citacao_de_zapi(corpo)
    reply_b64 = ""
    if cit.get("reply_de_status") and cit.get("reply_url"):
        bruto_previa = _baixar_https_bytes(str(cit.get("reply_url") or ""))
        if bruto_previa:
            reply_b64 = base64.b64encode(bruto_previa).decode("ascii")
    if not texto and not tipo_midia:
        return []
    _url, _canal, _secret, numero_loja, _token = zapi_cfg()
    loja = _telefone_zapi(numero_loja)
    sender = msg.get("sender") if isinstance(msg.get("sender"), dict) else {}
    recipient = msg.get("recipient") if isinstance(msg.get("recipient"), dict) else {}
    def _pessoa(valor: str) -> tuple[str, str]:
        s = str(valor or "").strip()
        if s.endswith("@lid"):
            return "", s
        return _telefone_zapi(s), ""

    sender_id, sender_lid = _pessoa(str(sender.get("identifier") or ""))
    recip_id, recip_lid = _pessoa(str(recipient.get("identifier") or ""))
    phone, phone_lid = _pessoa(str(msg.get("phone") or ""))
    jid_lid = jid_lid or sender_lid or recip_lid or phone_lid
    de_mim = bool(meta.get("from_me") or msg.get("fromMe") or (loja and sender_id == loja))
    if de_mim:
        telefone = recip_id or phone
        if loja and telefone == loja:
            telefone = sender_id if sender_id != loja else ""
    else:
        telefone = sender_id or phone
        if loja and telefone == loja:
            de_mim = True
            telefone = recip_id or phone
            if telefone == loja:
                telefone = ""
    if not telefone and not jid_lid:
        return []
    nome = str((sender.get("name") if not de_mim else "") or "")
    if nome == telefone:
        nome = ""
    return [
        {
            "jid": (telefone + "@s.whatsapp.net") if telefone else jid_lid,
            "texto": texto,
            "nome": nome,
            "wa_id": str(msg.get("_id") or msg.get("messageId") or msg.get("id") or ""),
            "de_mim": de_mim,
            "ts": _ts_envio_zapi(msg),
            "tipo_midia": tipo_midia,
            "midia_b64": midia_b64,
            "mime": mime,
            "midia_url": midia_url,
            "telefone": telefone,
            "jid_lid": jid_lid,
            "reply_wa_id": str(cit.get("reply_wa_id") or "")[:80],
            "reply_texto": str(cit.get("reply_texto") or "")[:200],
            "reply_de_status": bool(cit.get("reply_de_status")),
            "reply_midia_b64": reply_b64,
            "reply_mime": str(cit.get("reply_mime") or "")[:80],
            "reply_tipo_midia": str(cit.get("reply_tipo_midia") or "")[:16],
        }
    ]


def _midia_anexo_zapi(contents: list) -> tuple[str, str, str]:
    """Áudio (e só áudio) que chega com endereço do arquivo. Não baixa aqui."""
    if not isinstance(contents, list):
        return "", "", ""
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        tipo = str(bloco.get("type") or "").lower()
        if "audio" not in tipo and "ptt" not in tipo and not bloco.get("audio"):
            continue
        url = ""
        for chave in ("url", "fileUrl", "file_url", "mediaUrl", "media_url", "audioUrl", "link"):
            valor = bloco.get(chave)
            if isinstance(valor, str) and valor.startswith("http"):
                url = valor
                break
        if not url:
            for aninhado in ("file", "audio", "media"):
                extra = bloco.get(aninhado)
                if isinstance(extra, dict):
                    for chave in ("url", "link"):
                        valor = extra.get(chave)
                        if isinstance(valor, str) and valor.startswith("http"):
                            url = valor
                            break
                if url:
                    break
        mime = str(bloco.get("mime") or bloco.get("mimetype") or "audio/ogg")
        return url[:500], mime[:80], "audio"
    return "", "", ""


def status_de_zapi(corpo: dict) -> list[dict]:
    """Entrega e erro. A Z-API aceita o envio antes de o celular receber."""
    if not isinstance(corpo, dict):
        return []
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return []
    saida = []
    if str(msg.get("type") or "") == "DeliveryCallback":
        saida.append(
            {
                "wa_id": str(msg.get("messageId") or ""),
                "ack": 0 if msg.get("error") else 2,
                "erro": str(msg.get("error") or "")[:180],
            }
        )
    contents = msg.get("contents") if isinstance(msg.get("contents"), list) else []
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        tipo = str(bloco.get("type") or "")
        if tipo not in ("MessageStatusCallback", "DeliveryCallback", "ErrorCallback"):
            continue
        estado = bloco.get("state") if isinstance(bloco.get("state"), dict) else {}
        nome = str(estado.get("name") or "").upper()
        ack = {"SENT": 1, "RECEIVED": 2, "READ": 3, "PLAYED": 3, "READ_BY_ME": 3}.get(nome, 0)
        pedacos = []
        for origem in (bloco, estado, bloco.get("external_information") if isinstance(bloco.get("external_information"), dict) else {}):
            if not isinstance(origem, dict):
                continue
            for chave in ("error", "failedDescription", "message", "description", "reason", "error_title", "error_details", "details"):
                valor = str(origem.get(chave) or "").strip()
                if valor and valor not in pedacos:
                    pedacos.append(valor)
            erros = origem.get("errors")
            if isinstance(erros, list):
                for item in erros:
                    if isinstance(item, dict):
                        frase = str(item.get("message") or item.get("title") or item.get("details") or "").strip()
                        if frase and frase not in pedacos:
                            pedacos.append(frase)
        erro = " — ".join(pedacos)
        if nome in ("ERROR", "FAILED"):
            ack = 0
            erro = erro or nome
        saida.append(
            {
                "wa_id": str(msg.get("_id") or msg.get("messageId") or ""),
                "ack": ack,
                "erro": erro[:180],
            }
        )
    return [s for s in saida if s["wa_id"] and (s["ack"] or s["erro"])]


def _emoji_reacao_zapi(valor) -> str:
    if isinstance(valor, dict):
        valor = (
            valor.get("value")
            or valor.get("emoji")
            or valor.get("text")
            or valor.get("message")
            or ""
        )
    return str(valor or "").strip()[:8]


def _ids_reacao(*valores) -> list[str]:
    saida: list[str] = []
    for valor in valores:
        wid = _id_citacao_zapi(valor)
        if wid and wid not in saida:
            saida.append(wid)
    return saida


def _ids_alvo_bloco_zapi(bloco: dict) -> list[str]:
    if not isinstance(bloco, dict):
        return []
    ref = bloco.get("referenced_message") if isinstance(bloco.get("referenced_message"), dict) else {}
    if not ref and isinstance(bloco.get("referencedMessage"), dict):
        ref = bloco.get("referencedMessage")
    corpo_bloco = bloco.get("body") if isinstance(bloco.get("body"), dict) else {}
    return _ids_reacao(
        bloco.get("message_id_reply"),
        bloco.get("messageIdReply"),
        bloco.get("integration_id_reply"),
        bloco.get("integrationIdReply"),
        ref.get("identifier"),
        ref.get("messageId"),
        ref.get("message_id"),
        ref.get("id"),
        corpo_bloco.get("id"),
        corpo_bloco.get("messageId"),
        bloco.get("referencedMessageId"),
        bloco.get("messageId"),
    )


def reacoes_de_zapi(corpo: dict) -> list[dict]:
    """Reação do webhook. Não vira bolha de conversa."""
    if not isinstance(corpo, dict):
        return []
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return []
    meta = msg.get("metadata") if isinstance(msg.get("metadata"), dict) else {}
    emoji = ""
    ids: list[str] = []
    reac = msg.get("reaction") if isinstance(msg.get("reaction"), dict) else None
    if reac:
        emoji = _emoji_reacao_zapi(reac.get("value") if "value" in reac else reac)
        ids.extend(_ids_alvo_bloco_zapi(reac))
        ids = _ids_reacao(*ids)
    contents = msg.get("contents") if isinstance(msg.get("contents"), list) else []
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        tipo = str(bloco.get("type") or "").strip().lower()
        if tipo not in ("reaction", "reaction_message"):
            continue
        corpo_bloco = bloco.get("body") if isinstance(bloco.get("body"), dict) else {}
        if not emoji:
            emoji = _emoji_reacao_zapi(
                bloco.get("value")
                or bloco.get("reaction")
                or bloco.get("emoji")
                or bloco.get("message")
                or bloco.get("text")
                or corpo_bloco.get("value")
                or corpo_bloco.get("message")
                or corpo_bloco.get("emoji")
                or ""
            )
        ids = _ids_reacao(*ids, *_ids_alvo_bloco_zapi(bloco))
    if not ids:
        return []
    de_mim = bool(meta.get("from_me") or msg.get("fromMe") or corpo.get("fromMe"))
    return [{"target_wa_id": ids[0], "target_ids": ids, "emoji": emoji, "de_mim": de_mim}]


def _so_emoji_reacao(texto: str) -> bool:
    t = str(texto or "").strip()
    if not t or len(t) > 12:
        return False
    return not any(ch.isalnum() or ch.isspace() for ch in t)


def _texto_zapi_sem_midia(corpo: dict) -> str:
    if not isinstance(corpo, dict):
        return ""
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return ""
    texto = ""
    contents = msg.get("contents") if isinstance(msg.get("contents"), list) else []
    for bloco in contents:
        if not isinstance(bloco, dict):
            continue
        tipo = str(bloco.get("type") or "").strip().upper()
        if tipo in {"AUDIO", "IMAGE", "VIDEO", "DOCUMENT", "STICKER", "REACTION", "REACTION_MESSAGE"}:
            if tipo not in {"REACTION", "REACTION_MESSAGE"}:
                return ""
            continue
        for chave in ("message", "text", "caption", "body"):
            valor = bloco.get(chave)
            if isinstance(valor, dict):
                valor = valor.get("message") or valor.get("text") or ""
            if str(valor or "").strip():
                texto = str(valor).strip()
                break
        if texto:
            break
    if not texto:
        bruto = msg.get("text") if msg.get("text") is not None else msg.get("body")
        if isinstance(bruto, dict):
            texto = str(bruto.get("message") or bruto.get("text") or "")
        else:
            texto = str(bruto or "")
    return str(texto or "").strip()


def _ids_citacao_zapi(corpo: dict) -> list[str]:
    if not isinstance(corpo, dict):
        return []
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return []
    ids: list[str] = []
    for lista in (
        msg.get("contents") if isinstance(msg.get("contents"), list) else [],
        msg.get("attachments") if isinstance(msg.get("attachments"), list) else [],
    ):
        for bloco in lista:
            ids = _ids_reacao(*ids, *_ids_alvo_bloco_zapi(bloco if isinstance(bloco, dict) else {}))
    ids = _ids_reacao(
        *ids,
        msg.get("referenceMessageId"),
        corpo.get("referenceMessageId"),
        msg.get("message_id_reply"),
    )
    return ids


def reacao_citada_de_zapi(corpo: dict) -> dict | None:
    """Emoji sozinho citando outra mensagem. A loja às vezes manda a reação assim."""
    if reacoes_de_zapi(corpo):
        return None
    if not _so_emoji_reacao(_texto_zapi_sem_midia(corpo)):
        return None
    ids = _ids_citacao_zapi(corpo)
    if not ids:
        return None
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    meta = msg.get("metadata") if isinstance(msg, dict) and isinstance(msg.get("metadata"), dict) else {}
    de_mim = bool(
        (meta or {}).get("from_me")
        or (msg.get("fromMe") if isinstance(msg, dict) else False)
        or corpo.get("fromMe")
    )
    return {
        "target_wa_id": ids[0],
        "target_ids": ids,
        "emoji": _texto_zapi_sem_midia(corpo)[:8],
        "de_mim": de_mim,
    }


def _quem_avisou_zapi(corpo: dict) -> dict:
    vazio = {"jid": "", "telefone": "", "jid_lid": "", "nome": "", "de_mim": False, "wa_id": "", "ts": None}
    if not isinstance(corpo, dict):
        return vazio
    msg = corpo.get("message") if isinstance(corpo.get("message"), dict) else corpo
    if not isinstance(msg, dict):
        return vazio
    meta = msg.get("metadata") if isinstance(msg.get("metadata"), dict) else {}
    _url, _canal, _secret, numero_loja, _token = zapi_cfg()
    loja = _telefone_zapi(numero_loja)

    def _pessoa(valor: str) -> tuple[str, str]:
        s = str(valor or "").strip()
        if s.endswith("@lid"):
            return "", s
        return _telefone_zapi(s), ""

    sender = msg.get("sender") if isinstance(msg.get("sender"), dict) else {}
    recipient = msg.get("recipient") if isinstance(msg.get("recipient"), dict) else {}
    sender_id, sender_lid = _pessoa(str(sender.get("identifier") or ""))
    recip_id, recip_lid = _pessoa(str(recipient.get("identifier") or ""))
    phone, phone_lid = _pessoa(str(msg.get("phone") or corpo.get("phone") or ""))
    jid_lid = sender_lid or recip_lid or phone_lid
    de_mim = bool(meta.get("from_me") or msg.get("fromMe") or corpo.get("fromMe") or (loja and sender_id == loja))
    if de_mim:
        telefone = recip_id or phone
        if loja and telefone == loja:
            telefone = sender_id if sender_id != loja else ""
    else:
        telefone = sender_id or phone
        if loja and telefone == loja:
            de_mim = True
            telefone = recip_id or phone
            if telefone == loja:
                telefone = ""
    nome = str((sender.get("name") if not de_mim else "") or "")
    if nome == telefone:
        nome = ""
    return {
        "jid": (telefone + "@s.whatsapp.net") if telefone else jid_lid,
        "telefone": telefone,
        "jid_lid": jid_lid,
        "nome": nome,
        "de_mim": de_mim,
        "wa_id": str(msg.get("_id") or msg.get("messageId") or msg.get("id") or corpo.get("messageId") or "")[:80],
        "ts": _ts_envio_zapi(msg),
    }


def achar_mensagem_por_wa_ids(ids) -> WhatsAppMensagemAgro | None:
    vistos: list[str] = []
    for bruto in ids or []:
        wid = _id_citacao_zapi(bruto)
        if not wid or wid in vistos:
            continue
        vistos.append(wid)
        m = (
            WhatsAppMensagemAgro.objects.filter(wa_id=wid)
            .exclude(tipo_midia="reaction")
            .select_related("conversa")
            .first()
        )
        if m is not None:
            return m
    return None


def gravar_reacao_de_status(
    *,
    jid: str,
    telefone: str = "",
    jid_lid: str = "",
    nome: str = "",
    emoji: str = "",
    status_wa_id: str = "",
    evento_wa_id: str = "",
    ts=None,
    de_mim: bool = False,
    reply_midia_b64: str = "",
    reply_mime: str = "",
    reply_tipo_midia: str = "",
) -> WhatsAppMensagemAgro | None:
    """Reação do cliente num status. Aparece na conversa como Status, com a foto se houver."""
    em = str(emoji or "").strip()[:8]
    alvo = _id_citacao_zapi(status_wa_id)
    if not em or not alvo or de_mim:
        return None
    if not (jid or telefone or jid_lid):
        return None
    st = WhatsAppStatusAgro.objects.filter(wa_id=alvo).first()
    tem_foto = bool((reply_midia_b64 or "").strip()) or bool(st and str(getattr(st.arquivo, "name", "") or ""))
    tipo = (reply_tipo_midia or (st.tipo_midia if st else "") or "").strip().lower()
    if tem_foto and tipo == "sticker":
        rotulo = "Status · [figurinha]"
    elif tem_foto:
        rotulo = "Status · [imagem]"
    else:
        rotulo = "Status"
    evento = _id_citacao_zapi(evento_wa_id) or ("rst-" + alvo)[:80]
    msg, err = processar_entrada(
        jid=jid or (telefone + "@s.whatsapp.net" if telefone else jid_lid),
        texto=em,
        nome=nome,
        wa_id=evento,
        de_mim=False,
        ts=ts,
        telefone=telefone,
        jid_lid=jid_lid,
        reply_wa_id=alvo,
        reply_texto=rotulo,
        reply_de_status=True,
        reply_midia_b64=reply_midia_b64,
        reply_mime=reply_mime,
        reply_tipo_midia=reply_tipo_midia or ("image" if tem_foto else ""),
        historico=True,
    )
    if err == "duplicada":
        return WhatsAppMensagemAgro.objects.filter(wa_id=evento).first()
    if err or msg is None:
        return None
    conv = msg.conversa
    conv.ultima_em = timezone.now()
    conv.ultima_preview = _preview(msg.texto)
    conv.nao_lidas = int(conv.nao_lidas or 0) + 1
    iniciar_espera(conv, msg.criado_em, mensagem_id=msg.pk)
    conv.save(update_fields=["ultima_em", "ultima_preview", "nao_lidas", "aguardando_loja", "extras"])
    _bump_msg_rev(conv)
    return msg


def _texto_parece_grupo(valor) -> bool:
    s = str(valor or "").strip().lower()
    if not s:
        return False
    return "@g.us" in s or s.endswith("-group") or "-group@" in s


def aviso_e_de_grupo_zapi(corpo: dict) -> bool:
    """Reação ou aviso veio de grupo. Não é status da loja."""
    if not isinstance(corpo, dict):
        return False
    pilha = [corpo]
    vistos = 0
    while pilha and vistos < 80:
        item = pilha.pop()
        vistos += 1
        if isinstance(item, list):
            pilha.extend(item)
            continue
        if not isinstance(item, dict):
            continue
        if item.get("isGroup") or item.get("is_group") or item.get("fromGroup") or item.get("group_id"):
            return True
        info = item.get("internal_information")
        if isinstance(info, dict) and info.get("group_id"):
            return True
        for chave in (
            "phone",
            "chatId",
            "chat_id",
            "jid",
            "remoteJid",
            "from",
            "to",
            "chat",
            "group_id",
            "groupId",
        ):
            if _texto_parece_grupo(item.get(chave)):
                return True
        for valor in item.values():
            if isinstance(valor, (dict, list)):
                pilha.append(valor)
    return False


def receber_reacoes_zapi(corpo: dict) -> int:
    """Grava reação de conversa ou de status. Não manda WhatsApp."""
    avisos = list(reacoes_de_zapi(corpo))
    citada = reacao_citada_de_zapi(corpo)
    if citada:
        avisos.append(citada)
    if not avisos:
        return 0
    quem = _quem_avisou_zapi(corpo)
    cit = citacao_de_zapi(corpo)
    de_grupo = aviso_e_de_grupo_zapi(corpo)
    previa_b64 = ""
    if cit.get("reply_url"):
        bruto = _baixar_https_bytes(str(cit.get("reply_url") or ""))
        if bruto:
            previa_b64 = base64.b64encode(bruto).decode("ascii")
    n = 0
    for reac in avisos:
        ids = list(reac.get("target_ids") or [])
        if reac.get("target_wa_id"):
            ids = _ids_reacao(reac.get("target_wa_id"), *ids)
        alvo = achar_mensagem_por_wa_ids(ids)
        if alvo is not None:
            aplicar_reacao_wa(
                target_wa_id=alvo.wa_id,
                emoji=str(reac.get("emoji") or ""),
                from_me=bool(reac.get("de_mim") or quem.get("de_mim")),
            )
            n += 1
            continue
        if quem.get("de_mim") or de_grupo:
            n += 1
            continue
        status_id = ids[0] if ids else ""
        gravar_reacao_de_status(
            jid=str(quem.get("jid") or ""),
            telefone=str(quem.get("telefone") or ""),
            jid_lid=str(quem.get("jid_lid") or ""),
            nome=str(quem.get("nome") or ""),
            emoji=str(reac.get("emoji") or ""),
            status_wa_id=status_id,
            evento_wa_id=str(quem.get("wa_id") or ""),
            ts=quem.get("ts"),
            reply_midia_b64=previa_b64,
            reply_mime=str(cit.get("reply_mime") or ""),
            reply_tipo_midia=str(cit.get("reply_tipo_midia") or ""),
        )
        n += 1
    return n


def _agendar_envio_zapi(m: WhatsAppMensagemAgro) -> None:
    espera = 0.0
    if m.liberar_envio_em and m.liberar_envio_em > timezone.now():
        espera = (m.liberar_envio_em - timezone.now()).total_seconds()
    longe = timezone.now() + timedelta(days=1)
    WhatsAppMensagemAgro.objects.filter(pk=m.pk, pendente_envio=True).update(liberar_envio_em=longe)

    def _ir() -> None:
        timer = threading.Timer(max(0.2, espera), _enviar_zapi_id, args=(int(m.pk),))
        timer.daemon = True
        timer.start()

    transaction.on_commit(_ir)


def _enviar_zapi_id(mensagem_id: int) -> None:
    from django.db import close_old_connections

    close_old_connections()
    try:
        m = WhatsAppMensagemAgro.objects.select_related("conversa").get(pk=int(mensagem_id))
    except WhatsAppMensagemAgro.DoesNotExist:
        return
    if not m.pendente_envio or m.apagada:
        return
    try:
        wa_id = _enviar_zapi_mensagem(m)
    except Exception as exc:
        WhatsAppMensagemAgro.objects.filter(pk=m.pk, pendente_envio=True).update(
            pendente_envio=False,
            erro_envio=str(exc)[:180],
            liberar_envio_em=None,
        )
        m.conversa.refresh_from_db(fields=["extras"])
        _bump_msg_rev(m.conversa)
        return
    marcar_enviadas([m.pk], wa_id=wa_id, ack=0)
    close_old_connections()


def _imagem_ate_5mb(raw: bytes) -> bytes:
    """JPEG até 5 MB. Se já couber, devolve o arquivo. Se passar, reduz."""
    teto = MAX_IMAGEM_ZAPI_BYTES
    if raw and raw[:2] == b"\xff\xd8" and len(raw) <= teto:
        return raw
    from io import BytesIO

    from PIL import Image

    im = Image.open(BytesIO(raw))
    if im.mode != "RGB":
        im = im.convert("RGB")
    w0, h0 = im.size
    qualidade = 82
    escala = 1.0
    melhor = b""
    for _ in range(14):
        frame = im
        if escala < 0.999:
            frame = im.resize(
                (max(1, int(w0 * escala)), max(1, int(h0 * escala))),
                Image.Resampling.LANCZOS,
            )
        buf = BytesIO()
        frame.save(buf, format="JPEG", quality=qualidade, optimize=True)
        melhor = buf.getvalue()
        if len(melhor) <= teto:
            return melhor
        if qualidade > 48:
            qualidade -= 12
        else:
            escala *= 0.7
            qualidade = 70
        if escala < 0.12:
            break
    raise RuntimeError("Foto grande demais (máximo 5 MB).")


def _corpo_imagem_zapi(m: WhatsAppMensagemAgro, destino: str) -> dict:
    if not str(getattr(m.arquivo, "name", "") or ""):
        raise RuntimeError("Foto não ficou salva.")
    m.arquivo.open("rb")
    try:
        raw = m.arquivo.read()
    finally:
        m.arquivo.close()
    if not raw:
        raise RuntimeError("Foto vazia.")
    jpeg = _imagem_ate_5mb(raw)
    legenda = (m.texto or "").strip()
    if legenda in ("[imagem]", "[foto]", "[áudio]", "[figurinha]"):
        legenda = ""
    return {
        "phone": destino,
        "image": "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii"),
        "caption": legenda,
    }


def _bin_ffmpeg() -> str:
    base = Path(settings.BASE_DIR) / "whatsapp_atendimento" / "node_modules" / "ffmpeg-static"
    for nome in ("ffmpeg.exe", "ffmpeg"):
        caminho = base / nome
        if caminho.is_file():
            return str(caminho)
    return "ffmpeg"


def _ogg_crc(page: bytearray) -> int:
    tabela = getattr(_ogg_crc, "tabela", None)
    if tabela is None:
        tabela = []
        for i in range(256):
            r = i << 24
            for _ in range(8):
                r = ((r << 1) ^ 0x04C11DB7) & 0xFFFFFFFF if r & 0x80000000 else (r << 1) & 0xFFFFFFFF
            tabela.append(r)
        _ogg_crc.tabela = tabela
    crc = 0
    for b in page:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ tabela[((crc >> 24) & 0xFF) ^ b]
    return crc


def _opus_amostras_48k(config: int) -> int:
    c = config & 0x1F
    if c < 12:
        ms = (10, 20, 40, 60)[c % 4]
    elif c < 16:
        ms = 10 if c % 2 == 0 else 20
    else:
        ms = (2.5, 5, 10, 20)[c % 4]
    return int(round(ms * 48))


def _ogg_pacotes(buf: bytes) -> tuple[list[bytes], int, int]:
    pacotes: list[bytes] = []
    cur = bytearray()
    off = 0
    serial = 0
    pre_skip = 0
    while off + 27 <= len(buf):
        if buf[off : off + 4] != b"OggS":
            break
        serial = int.from_bytes(buf[off + 14 : off + 18], "little")
        nseg = buf[off + 26]
        tab = off + 27
        data = tab + nseg
        for s in range(nseg):
            ln = buf[tab + s]
            cur.extend(buf[data : data + ln])
            data += ln
            if ln < 255:
                pacotes.append(bytes(cur))
                cur = bytearray()
        off = data
    if cur:
        pacotes.append(bytes(cur))
    if len(pacotes) and len(pacotes[0]) >= 12 and pacotes[0][:8] == b"OpusHead":
        pre_skip = int.from_bytes(pacotes[0][10:12], "little")
    return pacotes, serial, pre_skip


def _tamanho_quadro_opus(ln: int) -> list[int]:
    if ln < 252:
        return [ln]
    b0 = 252 + (ln % 4)
    return [b0, (ln - b0) // 4]


def _pagina_ogg(tipo: int, granule: int, serial: int, seq: int, packet: bytes) -> bytes:
    segs: list[int] = []
    rem = len(packet)
    while rem >= 255:
        segs.append(255)
        rem -= 255
    segs.append(rem)
    header = bytearray(27 + len(segs))
    header[0:4] = b"OggS"
    header[5] = tipo & 0xFF
    header[6:14] = int(granule).to_bytes(8, "little")
    header[14:18] = (serial & 0xFFFFFFFF).to_bytes(4, "little")
    header[18:22] = (seq & 0xFFFFFFFF).to_bytes(4, "little")
    header[26] = len(segs)
    for i, seg in enumerate(segs):
        header[27 + i] = seg
    page = header + packet
    page[22:26] = _ogg_crc(page).to_bytes(4, "little")
    return bytes(page)


def _opus_code3(ogg: bytes, quadros_por_pacote: int = 3) -> bytes:
    """ffmpeg entrega Opus code 0. O celular só toca a nota de voz em code 3."""
    if quadros_por_pacote < 1 or quadros_por_pacote > 48:
        return ogg
    if len(ogg) < 4 or ogg[:4] != b"OggS":
        return ogg
    pacotes, serial, pre_skip = _ogg_pacotes(ogg)
    if len(pacotes) < 3 or pacotes[0][:8] != b"OpusHead":
        return ogg
    audio = pacotes[2:]
    if not audio or any(len(p) < 1 or (p[0] & 0x03) != 0 for p in audio):
        return ogg
    quadros = [
        {"cs": p[0] >> 2, "amostras": _opus_amostras_48k(p[0] >> 3), "dados": p[1:]}
        for p in audio
    ]
    saida = [
        _pagina_ogg(0x02, 0, serial, 0, pacotes[0]),
        _pagina_ogg(0x00, 0, serial, 1, pacotes[1]),
    ]
    seq = 2
    feitas = 0
    i = 0
    while i < len(quadros):
        cs = quadros[i]["cs"]
        grupo: list[bytes] = []
        while i < len(quadros) and len(grupo) < quadros_por_pacote and quadros[i]["cs"] == cs:
            grupo.append(quadros[i]["dados"])
            feitas += int(quadros[i]["amostras"])
            i += 1
        toc = ((cs << 2) | 3) & 0xFF
        conta = (0x80 | len(grupo)) & 0xFF
        tamanhos: list[int] = []
        for k in range(len(grupo) - 1):
            tamanhos.extend(_tamanho_quadro_opus(len(grupo[k])))
        packet = bytes([toc, conta, *tamanhos]) + b"".join(grupo)
        fim = 0x04 if i >= len(quadros) else 0x00
        saida.append(_pagina_ogg(fim, pre_skip + feitas, serial, seq, packet))
        seq += 1
    return b"".join(saida)


def _audio_pronto_zap(raw: bytes) -> tuple[bytes, str]:
    """Toda gravação passa no conversor e sai ogg/opus que o celular toca."""
    if not raw:
        raise RuntimeError("Áudio vazio.")
    if len(raw) > MAX_SAIDA_MIDIA_BYTES:
        raise RuntimeError("Áudio grande demais.")
    import os

    fd_in = fd_out = -1
    path_in = path_out = ""
    try:
        fd_in, path_in = tempfile.mkstemp(suffix=".bin")
        fd_out, path_out = tempfile.mkstemp(suffix=".ogg")
        os.write(fd_in, raw)
        os.close(fd_in)
        fd_in = -1
        os.close(fd_out)
        fd_out = -1
        proc = subprocess.run(
            [
                _bin_ffmpeg(),
                "-y",
                "-i",
                path_in,
                "-vn",
                "-ac",
                "1",
                "-ar",
                "48000",
                "-c:a",
                "libopus",
                "-b:a",
                "32k",
                "-application",
                "voip",
                "-frame_duration",
                "20",
                "-avoid_negative_ts",
                "make_zero",
                "-map_metadata",
                "-1",
                "-f",
                "ogg",
                path_out,
            ],
            capture_output=True,
            timeout=25,
        )
        if proc.returncode != 0:
            raise RuntimeError("Áudio não convertido.")
        with open(path_out, "rb") as fh:
            ogg = fh.read()
    except FileNotFoundError as exc:
        raise RuntimeError("Áudio não convertido.") from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("Áudio não convertido.") from exc
    finally:
        if fd_in >= 0:
            os.close(fd_in)
        if fd_out >= 0:
            os.close(fd_out)
        for caminho in (path_in, path_out):
            try:
                os.unlink(caminho)
            except OSError:
                pass
    pronto = _opus_code3(ogg)
    pacotes, _serial, _pre = _ogg_pacotes(pronto)
    if len(pacotes) < 3 or pacotes[2][:1] == b"" or (pacotes[2][0] & 0x03) != 3:
        raise RuntimeError("Áudio não convertido.")
    return pronto, "audio/ogg"


def _corpo_audio_zapi(m: WhatsAppMensagemAgro, destino: str) -> dict:
    if not str(getattr(m.arquivo, "name", "") or ""):
        raise RuntimeError("Áudio não ficou salvo.")
    m.arquivo.open("rb")
    try:
        raw = m.arquivo.read()
    finally:
        m.arquivo.close()
    pronto, mime = _audio_pronto_zap(raw)
    return {
        "phone": destino,
        "audio": f"data:{mime};base64," + base64.b64encode(pronto).decode("ascii"),
        "waveform": True,
    }


def _mime_figurinha_zapi(raw: bytes) -> str:
    if raw.startswith(b"RIFF") and raw[8:12] == b"WEBP":
        return "image/webp"
    if raw.startswith(b"\x89PNG"):
        return "image/png"
    if raw.startswith(b"\xff\xd8"):
        return "image/jpeg"
    return "image/webp"


def _corpo_figurinha_zapi(m: WhatsAppMensagemAgro, destino: str) -> dict:
    if not str(getattr(m.arquivo, "name", "") or ""):
        raise RuntimeError("Figurinha não ficou salva.")
    m.arquivo.open("rb")
    try:
        raw = m.arquivo.read()
    finally:
        m.arquivo.close()
    if not raw:
        raise RuntimeError("Figurinha vazia.")
    mime = _mime_figurinha_zapi(raw)
    return {
        "phone": destino,
        "sticker": f"data:{mime};base64," + base64.b64encode(raw).decode("ascii"),
    }


def _enviar_zapi_mensagem(m: WhatsAppMensagemAgro) -> str:
    _url, canal, secret, _numero, token = zapi_cfg()
    destino = (_jid_envio(m.conversa) or "").strip()
    numero = _telefone_zapi(getattr(m.conversa, "telefone", "") or "")
    if not numero and destino.endswith("@s.whatsapp.net"):
        numero = _telefone_zapi(destino.split("@")[0])
    tipo = (m.tipo_midia or "").strip().lower()
    if tipo and tipo not in ("", "text", "chat", "image", "audio", "sticker", "pix_copy"):
        raise RuntimeError("mídia pela Z-API ainda não")
    if not token:
        raise RuntimeError("canal sem token")
    destino_envio = destino if destino.endswith("@lid") else ""
    if not destino_envio and numero:
        try:
            req_chat = urllib.request.Request(
                f"https://zapi.omni.z-api.io/instances/{canal}/token/{token}/chats/{numero}",
                headers={"Authorization": "Bearer " + secret, "User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(req_chat, timeout=10) as resp:
                chat = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
            lid = str((chat or {}).get("lid") or "").strip()
            if lid.endswith("@lid"):
                destino_envio = lid
            elif lid.isdigit() and len(lid) >= 10:
                destino_envio = lid + "@lid"
        except Exception:
            destino_envio = ""
    if not destino_envio:
        raise RuntimeError("destino sem @lid")
    if tipo == "image":
        corpo = _corpo_imagem_zapi(m, destino_envio)
        caminho = "send-image"
    elif tipo == "sticker":
        corpo = _corpo_figurinha_zapi(m, destino_envio)
        caminho = "send-sticker"
    elif tipo == "audio":
        corpo = _corpo_audio_zapi(m, destino_envio)
        caminho = "send-audio"
    elif tipo == "pix_copy":
        _wa_i, wa_chave = _enviar_pix_zapi_loja(m.conversa, m.texto or "")
        return wa_chave
    else:
        corpo = {"phone": destino_envio, "message": m.texto or ""}
        caminho = "send-text"
    citado = str(getattr(m, "reply_wa_id", "") or "").strip()[:80]
    if citado:
        corpo["messageId"] = citado

    def _post_zapi(corpo_envio: dict) -> dict:
        req = urllib.request.Request(
            f"https://zapi.omni.z-api.io/channels/{canal}/token/{token}/{caminho}",
            data=json.dumps(corpo_envio).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer " + secret,
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            detalhe = exc.read().decode("utf-8", errors="replace")[:180]
            raise RuntimeError(detalhe or str(exc)) from exc
        data = json.loads(raw) if raw else {}
        return data if isinstance(data, dict) else {}

    try:
        data = _post_zapi(corpo)
    except RuntimeError:
        # Citação recusada não pode impedir o texto de sair.
        if not citado:
            raise
        corpo_solto = dict(corpo)
        corpo_solto.pop("messageId", None)
        data = _post_zapi(corpo_solto)
    return str(data.get("messageId") or data.get("id") or "")


_zapi_cache = {"em": 0.0, "payload": None}


def _zapi_get(caminho: str) -> tuple[int, dict]:
    url, _canal, secret, _numero, _token = zapi_cfg()
    req = urllib.request.Request(
        (url or "https://api.omni.z-api.io") + caminho,
        headers={"Authorization": "Bearer " + secret, "Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            bruto = resp.read().decode("utf-8", errors="replace")
            code = int(getattr(resp, "status", 200) or 200)
    except urllib.error.HTTPError as exc:
        bruto = exc.read().decode("utf-8", errors="replace")
        code = int(exc.code or 0)
    except Exception:
        return 0, {}
    try:
        data = json.loads(bruto) if bruto else {}
    except json.JSONDecodeError:
        data = {}
    return code, data if isinstance(data, dict) else {}


def _imagem_qr(valor) -> str:
    if isinstance(valor, dict):
        valor = valor.get("base64") or valor.get("image") or valor.get("qrcode") or ""
    bruto = str(valor or "").strip()
    if not bruto:
        return ""
    if bruto.startswith("data:image") or bruto.startswith("http://") or bruto.startswith("https://"):
        return bruto
    return "data:image/png;base64," + bruto


def _tela_zapi_ligada(numero: str) -> dict:
    return {
        "status": WhatsAppPonteEstadoAgro.STATUS_CONECTADO,
        "conectada": True,
        "ponte_viva": True,
        "numero": numero,
        "aviso": "",
        "qr": "",
        "pairing_code": "",
        "heartbeat_em": timezone.now().isoformat(),
    }


def zapi_tela() -> dict:
    """Número se a Z-API estiver ligada. QR só quando o status diz que caiu."""
    agora = _tempo.monotonic()
    guardado = _zapi_cache.get("payload")
    idade = agora - float(_zapi_cache.get("em") or 0)
    if isinstance(guardado, dict):
        teto = 6.0 if not guardado.get("conectada") else 20.0
        if idade < teto:
            return guardado
    _url, canal, _secret, numero_cfg, _token = zapi_cfg()
    code, status = _zapi_get(f"/v1/channels/{canal}/zapi/status")
    if code != 200 or "connected" not in status:
        if isinstance(guardado, dict) and guardado.get("conectada") and idade < 90:
            return guardado
        payload = _tela_zapi_ligada(numero_cfg)
    elif status.get("connected"):
        _code, aparelho = _zapi_get(f"/v1/channels/{canal}/zapi/device")
        numero = _telefone_zapi(str(aparelho.get("phone") or "")) or numero_cfg
        payload = _tela_zapi_ligada(numero)
    else:
        _code, qr_body = _zapi_get(f"/v1/channels/{canal}/zapi/qr-code/image")
        if qr_body.get("connected") is True:
            payload = _tela_zapi_ligada(numero_cfg)
        else:
            qr = _imagem_qr(qr_body.get("qrcode") or qr_body.get("value"))
            payload = {
                "status": WhatsAppPonteEstadoAgro.STATUS_QR if qr else WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO,
                "conectada": False,
                "ponte_viva": True,
                "numero": "",
                "aviso": "Desconectado",
                "qr": qr,
                "pairing_code": "",
                "heartbeat_em": timezone.now().isoformat(),
            }
    _zapi_cache["payload"] = payload
    _zapi_cache["em"] = agora
    return payload


def _sem_acento(s: str) -> str:
    n = unicodedata.normalize("NFD", s or "")
    return "".join(c for c in n if unicodedata.category(c) != "Mn")


def interpretar_consulta_fiado(texto: str, cfg: dict | None = None) -> bool:
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT, _casa_palavra, _palavras, cfg_flag

    c = cfg if cfg is not None else BOT_DEFAULT
    if not cfg_flag(c, "fiado_ligado"):
        return False
    t = _sem_acento(" ".join(str(texto or "").strip().lower().split()))
    if not t:
        return False
    if interpretar_loja(t, c):
        return False
    if interpretar_pedido_pix(t, c):
        return False
    return _casa_palavra(t, _palavras(c.get("fiado_palavras") or ""))


def interpretar_pedido_pix(texto: str, cfg: dict | None = None) -> bool:
    """Cliente pediu a chave Pix (só se recurso Fiado+Pix ligado)."""
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT, _casa_palavra, _palavras
    from produtos.atendimento_whatsapp_recursos import recurso_on

    c = cfg if cfg is not None else BOT_DEFAULT
    if not recurso_on(c, "feat_fiado_pix"):
        return False
    t = _sem_acento(" ".join(str(texto or "").strip().lower().split()))
    if not t:
        return False
    if interpretar_loja(t, c):
        return False
    palavras = _palavras(c.get("pix_palavras") or BOT_DEFAULT.get("pix_palavras") or "")
    if not palavras:
        palavras = _palavras("pix, chave pix, manda pix")
    return _casa_palavra(t, palavras)


PIX_COPY_SEP = "|||PIX|||"


def _intro_pix_limpo(cfg: dict) -> str:
    empresa = str(cfg.get("nome_empresa") or "loja").strip() or "loja"
    titular = str(cfg.get("pix_titular") or "").strip()
    linhas = [f"Chave Pix da *{empresa}*"]
    if titular:
        linhas.append(f"Titular: *{titular}*")
    linhas.append("Toque em *Copiar chave Pix* abaixo.")
    return "\n".join(linhas)


def _partir_texto_pix_copy(texto: str) -> tuple[str, str]:
    bruto = str(texto or "")
    if PIX_COPY_SEP in bruto:
        intro, chave = bruto.split(PIX_COPY_SEP, 1)
        return intro.strip(), chave.strip().replace("\u200b", "")
    return bruto.strip(), ""


def montar_pix_copy_texto(cfg: dict | None = None) -> str:
    """Texto da fila com intro + separador + chave (botão na ponte ou Z-API)."""
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

    c = cfg if cfg is not None else BOT_DEFAULT
    chave = str(c.get("pix_chave") or "").strip()
    if not chave:
        sem = str(c.get("msg_pix_sem_chave") or BOT_DEFAULT.get("msg_pix_sem_chave") or "").strip()
        return sem
    lote = montar_lote_pix(c)
    intro = lote[0] if lote else _intro_pix_limpo(c)
    return f"{intro}\n{PIX_COPY_SEP}\n{chave}"


def montar_lote_pix(cfg: dict | None = None) -> list[str]:
    """Intro limpa + chave sozinha (funciona em celular, Web e SisVale)."""
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

    c = cfg if cfg is not None else BOT_DEFAULT
    chave = str(c.get("pix_chave") or "").strip()
    if not chave:
        sem = str(c.get("msg_pix_sem_chave") or BOT_DEFAULT.get("msg_pix_sem_chave") or "").strip()
        return [sem] if sem else []
    titular = str(c.get("pix_titular") or "").strip()
    titular_linha = f"Titular: *{titular}*\n" if titular else ""
    tpl = str(c.get("msg_pix_chave") or BOT_DEFAULT.get("msg_pix_chave") or "")
    intro = (
        tpl.replace("{chave}", "")
        .replace("{titular}", titular)
        .replace("{titular_linha}", titular_linha)
        .replace("{empresa}", str(c.get("nome_empresa") or "loja"))
        .strip()
    )
    if (not intro) or ("{" in intro) or ("}" in intro):
        intro = _intro_pix_limpo(c)
    # Evita o Zap virar telefone clicável (liga em vez de copiar)
    chave_envio = _chave_pix_anti_link(chave)
    return [intro, chave_envio]


def _chave_pix_anti_link(chave: str) -> str:
    """Insere espaço invisível em chave só-número pra não virar link de ligar."""
    c = (chave or "").strip()
    dig = re.sub(r"\D+", "", c)
    if dig and dig == re.sub(r"\D+", "", c) and len(dig) >= 10:
        # zero-width space no meio — ainda dá pra copiar no celular
        mid = len(dig) // 2
        return dig[:mid] + "\u200b" + dig[mid:]
    return c


def enfileirar_pix_com_botao(conversa: WhatsAppConversaAgro, cfg: dict | None = None) -> None:
    """1 msg pix_copy: intro + botão Copiar na ponte ou send-button-pix na Z-API."""
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

    c = cfg if cfg is not None else BOT_DEFAULT
    texto = montar_pix_copy_texto(c)
    if not str(texto or "").strip() or PIX_COPY_SEP not in texto:
        if texto:
            _enviar_lote_bot(conversa, [texto], c)
        return
    _enfileirar_saida(
        conversa,
        texto[:TEXTO_MAX],
        direcao=WhatsAppMensagemAgro.DIRECAO_BOT,
        autor="Bot",
        tipo_midia="pix_copy",
    )


def _zapi_destino_lid(conversa: WhatsAppConversaAgro) -> str:
    _url, canal, secret, _numero, token = zapi_cfg()
    destino = (_jid_envio(conversa) or "").strip()
    numero = _telefone_zapi(getattr(conversa, "telefone", "") or "")
    if not numero and destino.endswith("@s.whatsapp.net"):
        numero = _telefone_zapi(destino.split("@")[0])
    destino_envio = destino if destino.endswith("@lid") else ""
    if not destino_envio and numero and token:
        try:
            req_chat = urllib.request.Request(
                f"https://zapi.omni.z-api.io/instances/{canal}/token/{token}/chats/{numero}",
                headers={"Authorization": "Bearer " + secret, "User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(req_chat, timeout=10) as resp:
                chat = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
            lid = str((chat or {}).get("lid") or "").strip()
            if lid.endswith("@lid"):
                destino_envio = lid
            elif lid.isdigit() and len(lid) >= 10:
                destino_envio = lid + "@lid"
        except Exception:
            destino_envio = ""
    return destino_envio


def _enviar_pix_zapi_loja(conversa: WhatsAppConversaAgro, texto_pix: str) -> tuple[str, str]:
    """Loja Z-API: 2× send-text (intro formatada + chave sozinha). Sem send-button-pix."""
    intro, chave = _partir_texto_pix_copy(texto_pix)
    if not chave:
        raise RuntimeError("Pix sem chave.")
    if not _zapi_destino_lid(conversa):
        raise RuntimeError("destino sem @lid")
    wa_intro = ""
    if intro:
        wa_intro = _zapi_enviar_texto_conversa(conversa, intro)
        if not wa_intro:
            raise RuntimeError("Z-API não enviou o texto da chave Pix.")
        wa_intro = wa_intro[:80]
    chave_sozinha = _chave_pix_anti_link(chave)
    wa_chave = _zapi_enviar_texto_conversa(conversa, chave_sozinha)
    if not wa_chave:
        raise RuntimeError("Z-API não enviou a chave Pix.")
    return wa_intro, wa_chave[:80]


def _zapi_enviar_texto_conversa(conversa: WhatsAppConversaAgro, mensagem: str) -> str:
    _url, canal, secret, _numero, token = zapi_cfg()
    destino_envio = _zapi_destino_lid(conversa)
    if not destino_envio or not token:
        return ""
    corpo = {"phone": destino_envio, "message": str(mensagem or "").strip()}
    req = urllib.request.Request(
        f"https://zapi.omni.z-api.io/channels/{canal}/token/{token}/send-text",
        data=json.dumps(corpo).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + secret,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    data = json.loads(raw) if raw else {}
    if not isinstance(data, dict):
        return ""
    return str(data.get("messageId") or data.get("id") or "")[:80]


def enviar_pix_copy_atendente(
    *,
    conversa_id: int,
    autor: str = "",
    cfg: dict | None = None,
) -> tuple[bool, str]:
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.models import WhatsAppConversaAgro

    c = cfg if cfg is not None else carregar_bot()
    if not str(c.get("pix_chave") or "").strip():
        return False, "Chave Pix não configurada neste bot."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return False, "Conversa não encontrada."
    texto = montar_pix_copy_texto(c)
    if not texto:
        return False, "Não foi possível montar a chave Pix."
    if PIX_COPY_SEP not in texto:
        m = _enfileirar_saida(
            conv,
            texto[:TEXTO_MAX],
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            autor=autor or "Loja",
        )
        if m.pendente_envio:
            return True, ""
        return False, "Não enfileirou a mensagem Pix."
    via_zapi = zapi_modo_servico()
    intro, chave = _partir_texto_pix_copy(texto)
    chave_txt = _chave_pix_anti_link(chave)
    if via_zapi:
        if not _zapi_destino_lid(conv):
            return False, "destino sem @lid"
        op = (autor or "Loja")[:120]
        try:
            if intro:
                wa_intro = _zapi_enviar_texto_conversa(conv, intro)
                if not wa_intro:
                    raise RuntimeError("Z-API não enviou o texto da chave Pix.")
                _enfileirar_saida(
                    conv,
                    intro[:TEXTO_MAX],
                    direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
                    autor=op,
                    ja_enviado=True,
                    wa_id=wa_intro[:80],
                    agendar_zapi=False,
                )
            wa_chave = _zapi_enviar_texto_conversa(conv, chave_txt)
            if not wa_chave:
                raise RuntimeError("Z-API não enviou a chave Pix.")
            _enfileirar_saida(
                conv,
                chave_txt[:TEXTO_MAX],
                direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
                autor=op,
                ja_enviado=True,
                wa_id=wa_chave[:80],
                agendar_zapi=False,
            )
        except Exception as exc:
            err = str(exc)[:180]
            conv.refresh_from_db(fields=["extras"])
            _bump_msg_rev(conv)
            return False, err
        _bump_msg_rev(conv)
        return True, ""
    _enfileirar_saida(
        conv,
        texto[:TEXTO_MAX],
        direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
        autor=autor or "Loja",
        tipo_midia="pix_copy",
    )
    return True, ""


PIX_COOLDOWN_SEG = 3600


def pix_bloqueado_na_hora(extras, *, agora=None) -> bool:
    """True se a chave já foi enviada nesta conversa há menos de 1 hora."""
    if not isinstance(extras, dict):
        return False
    raw = str(extras.get("pix_enviado_em") or "").strip()
    if not raw:
        return False
    try:
        quando = datetime.fromisoformat(raw)
    except ValueError:
        return False
    if timezone.is_naive(quando):
        quando = timezone.make_aware(quando, timezone.get_current_timezone())
    agora = agora or timezone.now()
    return (agora - quando).total_seconds() < PIX_COOLDOWN_SEG


def montar_texto_pix(cfg: dict | None = None) -> str:
    """Compat: texto único."""
    lote = montar_lote_pix(cfg)
    return "\n\n".join(lote) if lote else ""


def _fmt_rs(val) -> str:
    from produtos.caixa_util import format_moeda_br

    return f"R$ {format_moeda_br(val)}"


def montar_texto_fiado(telefone: str, cfg: dict | None = None) -> str:
    from decimal import Decimal

    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT
    from produtos.models import FiadoTituloAgro

    c = cfg if cfg is not None else BOT_DEFAULT
    cli_rec = _cadastro_ficha_por_telefone(telefone)
    if cli_rec == "varios":
        return str(c.get("msg_fiado_varios") or BOT_DEFAULT["msg_fiado_varios"])
    if not isinstance(cli_rec, dict) or not cli_rec.get("id"):
        return str(c.get("msg_fiado_sem_cadastro") or BOT_DEFAULT["msg_fiado_sem_cadastro"])
    cli = ClienteAgro.objects.filter(pk=int(cli_rec["id"]), ativo=True).first()
    if cli is None:
        return str(c.get("msg_fiado_sem_cadastro") or BOT_DEFAULT["msg_fiado_sem_cadastro"])
    qs = (
        FiadoTituloAgro.objects.filter(cliente_agro_id=cli.pk)
        .exclude(
            situacao__in=(
                FiadoTituloAgro.Situacao.QUITADO,
                FiadoTituloAgro.Situacao.CANCELADO,
            )
        )
        .order_by("vencimento", "pk")
    )
    linhas = []
    total = Decimal("0.00")
    max_p = int(c.get("fiado_max_parcelas") or 8)
    for tit in qs:
        s = tit.saldo_aberto
        if s <= 0:
            continue
        total += s
        venc = tit.vencimento.strftime("%d/%m") if tit.vencimento else "—"
        linhas.append(f"• {venc} · {_fmt_rs(s)}")
    nome = (cli.nome or "cliente").strip()
    if not linhas:
        tpl = str(c.get("msg_fiado_vazio") or BOT_DEFAULT["msg_fiado_vazio"])
        return tpl.replace("{nome}", nome)
    extra = ""
    mostrar = linhas[:max_p]
    if len(linhas) > max_p:
        extra = f"\n… e mais {len(linhas) - max_p} parcela(s)."
    corpo = "\n".join(mostrar) + extra
    tpl = str(c.get("msg_fiado_aberto") or BOT_DEFAULT["msg_fiado_aberto"])
    out = (
        tpl.replace("{nome}", nome)
        .replace("{total}", _fmt_rs(total))
        .replace("{linhas}", corpo)
        .replace("{empresa}", str(c.get("nome_empresa") or ""))
    )
    from produtos.atendimento_whatsapp_recursos import recurso_on

    if recurso_on(c, "feat_fiado_pix"):
        out += str(c.get("msg_fiado_pix_extra") or BOT_DEFAULT.get("msg_fiado_pix_extra") or "")
    return out


def interpretar_loja(texto: str, cfg: dict | None = None) -> str:
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT, _casa_palavra, _palavras

    c = cfg if cfg is not None else BOT_DEFAULT
    t = _sem_acento(" ".join(str(texto or "").strip().lower().split()))
    if not t:
        return ""
    id1 = str(c.get("loja1_id") or WhatsAppConversaAgro.LOJA_CENTRO).strip().lower()
    id2 = str(c.get("loja2_id") or WhatsAppConversaAgro.LOJA_VILA).strip().lower()
    if id1 not in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        id1 = WhatsAppConversaAgro.LOJA_CENTRO
    if id2 not in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        id2 = WhatsAppConversaAgro.LOJA_VILA
    if _casa_palavra(t, _palavras(c.get("loja1_palavras") or "")):
        return id1
    if _casa_palavra(t, _palavras(c.get("loja2_palavras") or "")):
        return id2
    return ""


def jid_para_telefone(jid: str) -> str:
    raw = (jid or "").split("@", 1)[0]
    return re.sub(r"\D+", "", raw)[:32]


def _telefone_real(s: str) -> str:
    """Só número de celular (10–13 dígitos). ID @lid não é telefone."""
    j = (s or "").strip().lower()
    if j.endswith("@lid"):
        return ""
    d = re.sub(r"\D+", "", s or "")
    if 10 <= len(d) <= 13:
        return d
    return ""


def _chaves_nome_loja(cfg: dict | None) -> set[str]:
    """Nomes da própria loja — não podem aparecer como cliente na lista."""
    out: set[str] = set()
    for k in ("nome_empresa", "nome_zap_loja"):
        c = _nome_chave(str((cfg or {}).get(k) or ""))
        if len(c) >= 4:
            out.add(c)
    return out


def _nome_e_da_loja(nome: str, cfg: dict | None) -> bool:
    if cfg is None:
        try:
            from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve

            cfg = carregar_bot_leve()
        except Exception:
            cfg = {}
    c = _nome_chave(nome)
    return bool(c) and c in _chaves_nome_loja(cfg)


def lembrar_nome_zap_loja(nome: str) -> None:
    """Guarda o pushName da conta da loja (mensagem enviada pelo celular da loja)."""
    n = (nome or "").strip()[:120]
    if len(_nome_chave(n)) < 4:
        return
    from produtos.atendimento_whatsapp_bot_config import CHAVE_DEFAULT, carregar_bot_leve
    from produtos.models import WhatsAppBotConfigAgro

    obj, _ = WhatsAppBotConfigAgro.objects.get_or_create(chave=CHAVE_DEFAULT)
    dados = dict(obj.dados) if isinstance(obj.dados, dict) else {}
    if _nome_chave(str(dados.get("nome_zap_loja") or "")) == _nome_chave(n):
        return
    dados["nome_zap_loja"] = n
    obj.dados = dados
    obj.save(update_fields=["dados", "atualizado_em"])
    cache = getattr(carregar_bot_leve, "_cache", None)
    if isinstance(cache, dict):
        cache.clear()


def corrigir_nomes_que_sao_da_loja(*, cfg: dict | None = None) -> int:
    """Tira da lista o nome longo da loja e recalcula o do cliente.

    O padrão curto «GM Agro» não varre a tabela. Nome repetido só vira nome da
    loja com 8+ chats e 10+ letras (backfill). Quatro clientes com o mesmo nome
    longo continuam como estão.
    """
    import time

    from django.db.models import Count

    from produtos.atendimento_whatsapp_bot_config import carregar_bot

    agora = time.monotonic()
    ultimo = float(getattr(corrigir_nomes_que_sao_da_loja, "_mono", 0.0) or 0.0)
    if ultimo and (agora - ultimo) < 90.0:
        return 0
    corrigir_nomes_que_sao_da_loja._mono = agora  # type: ignore[attr-defined]

    cfg = cfg if cfg is not None else carregar_bot()
    proib = {c for c in _chaves_nome_loja(cfg) if len(c) >= 10}
    for row in (
        WhatsAppConversaAgro.objects.exclude(nome="")
        .values("nome")
        .annotate(qtd=Count("id"))
        .filter(qtd__gte=8)
    ):
        bruto = str(row.get("nome") or "")
        chave = _nome_chave(bruto)
        if len(chave) < 10 or chave in proib:
            continue
        proib.add(chave)
        lembrar_nome_zap_loja(bruto)
        cfg = dict(cfg)
        cfg["nome_zap_loja"] = bruto
    precisa = []
    for conv in WhatsAppConversaAgro.objects.iterator():
        tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
        chave = _nome_chave(conv.nome)
        if chave in proib or not (conv.nome or "").strip() or _nome_parece_telefone(conv.nome, tel):
            precisa.append(conv)
    if not precisa:
        return 0
    mapa = _nomes_conhecidos_por_conversa(precisa, cfg)
    n = 0
    for conv in precisa:
        tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
        novo = mapa.get(int(conv.pk)) or ""
        if _nome_chave(conv.nome) in proib and not novo:
            novo = (tel or "")[:120]
        if not novo or novo == (conv.nome or ""):
            continue
        conv.nome = novo[:120]
        conv.save(update_fields=["nome"])
        n += 1
    return n


def _indice_cadastro_por_sufixo() -> dict[str, str]:
    """Número só com dígitos → nome. Vale com máscara no cadastro (13) 99601-0981."""
    import time

    agora = time.monotonic()
    cache = getattr(_indice_cadastro_por_sufixo, "_cache", None)
    if isinstance(cache, dict) and (agora - float(cache.get("t") or 0)) < 90.0:
        return cache.get("idx") or {}
    from produtos.models import ClienteAgro

    idx: dict[str, str] = {}
    for cli in ClienteAgro.objects.filter(ativo=True).only("nome", "whatsapp").iterator():
        nome = (cli.nome or "").strip()
        dig = re.sub(r"\D+", "", cli.whatsapp or "")
        if len(dig) < 10 or not nome:
            continue
        idx[dig[-11:] if len(dig) >= 11 else dig] = nome[:120]
        if len(dig) >= 10:
            idx.setdefault(dig[-10:], nome[:120])
    _indice_cadastro_por_sufixo._cache = {"t": agora, "idx": idx}  # type: ignore[attr-defined]
    return idx


def _variantes_telefone(tel: str) -> list[str]:
    d = re.sub(r"\D+", "", tel or "")
    out: list[str] = []
    if 10 <= len(d) <= 13:
        out.append(d)
        if len(d) >= 11:
            out.append(d[-11:])
        if d.startswith("55") and len(d) >= 12:
            out.append(d[2:])
    visto: list[str] = []
    for item in out:
        if item not in visto:
            visto.append(item)
    return visto


def _nomes_conhecidos_por_conversa(convs: list, cfg: dict | None) -> dict[int, str]:
    """Cadastro primeiro, depois a agenda."""
    from django.db.models import Q

    infos = []
    variantes: set[str] = set()
    jids: set[str] = set()
    for conv in convs:
        tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
        vars_tel = _variantes_telefone(tel)
        infos.append((conv, tel, vars_tel))
        variantes.update(vars_tel)
        if conv.jid:
            jids.add(conv.jid)
        if conv.jid_lid:
            jids.add(conv.jid_lid)
    agenda: dict[tuple[str, str], str] = {}
    if jids or variantes:
        q = Q()
        if jids:
            q |= Q(jid__in=list(jids))
        if variantes:
            q |= Q(telefone__in=list(variantes))
        for ag in WhatsAppAgendaContatoAgro.objects.exclude(nome="").filter(q).only("jid", "telefone", "nome"):
            nome = (ag.nome or "").strip()
            if not nome or _nome_e_da_loja(nome, cfg) or _nome_parece_telefone(nome, ag.telefone):
                continue
            if ag.jid:
                agenda[("j", ag.jid)] = nome
            dig = re.sub(r"\D+", "", ag.telefone or "")
            if dig:
                agenda[("t", dig)] = nome
                if len(dig) >= 11:
                    agenda[("t", dig[-11:])] = nome
                if len(dig) >= 10:
                    agenda[("t", dig[-10:])] = nome
    cadastro = _indice_cadastro_por_sufixo()
    out: dict[int, str] = {}
    for conv, tel, vars_tel in infos:
        def _agenda_deste() -> str:
            ag_nome = agenda.get(("j", conv.jid)) or agenda.get(("j", conv.jid_lid or "")) or ""
            if ag_nome:
                return ag_nome
            for v in vars_tel:
                ag_nome = agenda.get(("t", v)) or agenda.get(("t", v[-11:] if len(v) >= 11 else v)) or ""
                if not ag_nome and len(v) >= 10:
                    ag_nome = agenda.get(("t", v[-10:])) or ""
                if ag_nome:
                    return ag_nome
            return ""

        hit = ""
        for v in vars_tel:
            chaves = [v]
            if len(v) >= 11:
                chaves.append(v[-11:])
            if len(v) >= 10:
                chaves.append(v[-10:])
            for chave in chaves:
                hit = cadastro.get(chave) or ""
                if hit:
                    break
            if hit:
                break
        agenda_nome = _agenda_deste()
        if hit and _nome_cadastro_misturado(hit) and agenda_nome:
            hit = agenda_nome
        elif not hit:
            hit = agenda_nome
        if hit and (_nome_e_da_loja(hit, cfg) or _nome_parece_telefone(hit, tel)):
            hit = ""
        if hit:
            out[int(conv.pk)] = hit[:120]
    return out


def aplicar_nome_cadastro(conv: WhatsAppConversaAgro, *, perfil: str = "", cfg: dict | None = None) -> None:
    from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

    if _nome_e_da_loja(perfil, cfg):
        perfil = ""
    if _nome_e_da_loja(conv.nome, cfg):
        conv.nome = ""
    nome_antes = (conv.nome or "").strip()
    tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
    raw = str((cfg or {}).get("nome_fontes") or BOT_DEFAULT.get("nome_fontes") or "")
    ordem = []
    for p in raw.replace(";", ",").split(","):
        k = p.strip().lower()
        if k in ("cadastro", "agenda", "perfil", "telefone") and k not in ordem:
            ordem.append(k)
    for k in ("cadastro", "agenda", "perfil", "telefone"):
        if k not in ordem:
            ordem.append(k)
    for fonte in ordem:
        hit = ""
        if fonte == "cadastro" and tel:
            rec = _cadastro_ficha_por_telefone(tel)
            if isinstance(rec, dict):
                hit = str(rec.get("nome") or "").strip()
        elif fonte == "agenda":
            ag = WhatsAppAgendaContatoAgro.objects.filter(jid=conv.jid).only("nome").first()
            if ag is None and (conv.jid_lid or ""):
                ag = WhatsAppAgendaContatoAgro.objects.filter(jid=conv.jid_lid).only("nome").first()
            if ag is None and tel:
                tels = {tel}
                if len(tel) >= 11:
                    tels.add(tel[-11:])
                ag = WhatsAppAgendaContatoAgro.objects.filter(telefone__in=list(tels)).exclude(nome="").only("nome").first()
            hit = ((ag.nome if ag else "") or "").strip()
        elif fonte == "perfil":
            hit = (perfil or "").strip()
        elif fonte == "telefone":
            # Eco do celular manda perfil vazio. Não troca o nome do cliente pelo número.
            if (
                not (perfil or "").strip()
                and nome_antes
                and not _nome_parece_telefone(nome_antes, tel)
            ):
                conv.nome = nome_antes[:120]
                return
            hit = tel
        if not hit:
            continue
        if _nome_e_da_loja(hit, cfg):
            continue
        if fonte != "telefone" and _nome_parece_telefone(hit, tel):
            continue
        conv.nome = hit[:120]
        return


def aplicar_nome_agenda(conv: WhatsAppConversaAgro) -> None:
    aplicar_nome_cadastro(conv)


def _nome_parece_telefone(nome: str, telefone: str) -> bool:
    raw = nome or ""
    # «Amanda Dias 8869» tem letras. Não é telefone só porque o número acaba em 8869.
    if len(re.sub(r"[^A-Za-zÀ-ÿ]", "", raw)) >= 2:
        return False
    n = re.sub(r"\D+", "", raw)
    t = re.sub(r"\D+", "", telefone or "")
    if len(n) < 8 or not t:
        return False
    return n == t or n.endswith(t) or t.endswith(n)


def _nome_cadastro_misturado(nome: str) -> bool:
    n = nome or ""
    return "\\" in n or "|" in n or "/" in n


def _ext_midia(tipo: str, mime: str, nome: str) -> str:
    n = (nome or "").lower()
    for ext in (".jpg", ".jpeg", ".png", ".webp", ".ogg", ".opus", ".mp3", ".m4a", ".mp4", ".webm", ".pdf"):
        if n.endswith(ext):
            return ext if ext != ".jpeg" else ".jpg"
    m = (mime or "").lower()
    if "pdf" in m:
        return ".pdf"
    if "png" in m:
        return ".png"
    if "webp" in m:
        return ".webp"
    if "webm" in m:
        return ".webm"
    if "ogg" in m or "opus" in m:
        return ".ogg"
    if "mpeg" in m or "mp3" in m:
        return ".mp3"
    if "mp4" in m:
        return ".mp4"
    if tipo == "sticker":
        return ".webp"
    if tipo == "image":
        return ".jpg"
    if tipo == "audio":
        return ".ogg"
    if tipo == "video":
        return ".mp4"
    return ".bin"


def _b64_para_bytes(midia_b64: str, *, teto: int = MAX_MIDIA_BYTES) -> tuple[bytes | None, str]:
    raw_b64 = (midia_b64 or "").strip()
    if not raw_b64:
        return None, ""
    if "," in raw_b64 and raw_b64[:5].lower() == "data:":
        raw_b64 = raw_b64.split(",", 1)[1]
    try:
        raw = base64.b64decode(raw_b64)
    except Exception:
        return None, "Arquivo inválido."
    if not raw:
        return None, "Arquivo vazio."
    if len(raw) > int(teto):
        mb = max(1, int(round(int(teto) / (1024 * 1024))))
        return None, f"Arquivo grande demais (máximo {mb} MB). Mande um arquivo menor."
    return raw, ""


def anexar_midia(
    msg: WhatsAppMensagemAgro,
    *,
    tipo_midia: str = "",
    midia_b64: str = "",
    midia_raw: bytes | None = None,
    mime: str = "",
    nome_arquivo: str = "",
    teto: int = MAX_MIDIA_BYTES,
) -> str:
    tipo = (tipo_midia or "").strip().lower()[:16]
    if tipo:
        msg.tipo_midia = tipo
    raw = midia_raw
    if raw is None:
        raw, err = _b64_para_bytes(midia_b64, teto=teto)
        if err:
            return err
    if not raw:
        return ""
    if len(raw) > int(teto):
        mb = max(1, int(round(int(teto) / (1024 * 1024))))
        return f"Arquivo grande demais (máximo {mb} MB). Mande um arquivo menor."
    ext = _ext_midia(tipo, mime, nome_arquivo)
    fname = f"{uuid.uuid4().hex[:16]}{ext}"
    msg.arquivo.save(fname, ContentFile(raw), save=False)
    return ""


def guardar_figurinha(raw: bytes, mime: str = "") -> None:
    """Guarda a figurinha recebida. A mesma imagem não entra duas vezes."""
    if not raw or len(raw) > MAX_SAIDA_MIDIA_BYTES:
        return
    chave = hashlib.sha256(raw).hexdigest()
    if WhatsAppFigurinhaAgro.objects.filter(chave=chave).exists():
        return
    if raw.startswith(b"\x89PNG"):
        ext = ".png"
    elif raw.startswith(b"\xff\xd8"):
        ext = ".jpg"
    else:
        ext = ".webp"
    obj = WhatsAppFigurinhaAgro(chave=chave, mime=(mime or "image/webp")[:40])
    try:
        obj.arquivo.save(f"{chave[:16]}{ext}", ContentFile(raw), save=True)
    except IntegrityError:
        return


def guardar_figurinha_da_mensagem(msg: WhatsAppMensagemAgro) -> str:
    """Copia a figurinha da conversa para a gaveta. Só quando a pessoa pede."""
    if (msg.tipo_midia or "") != "sticker":
        return "nao"
    if not getattr(msg.arquivo, "name", ""):
        return "sem_arquivo"
    try:
        fh = msg.arquivo.open("rb")
        try:
            raw = fh.read()
        finally:
            fh.close()
    except Exception:
        return "sem_arquivo"
    if not raw:
        return "sem_arquivo"
    chave = hashlib.sha256(raw).hexdigest()
    if WhatsAppFigurinhaAgro.objects.filter(chave=chave).exists():
        return "ja"
    guardar_figurinha(raw, "image/webp")
    if WhatsAppFigurinhaAgro.objects.filter(chave=chave).exists():
        return "salva"
    return "sem_arquivo"


def favoritar_figurinha(mensagem_id: int) -> tuple[bool, str]:
    try:
        mid = int(mensagem_id or 0)
    except (TypeError, ValueError):
        mid = 0
    msg = WhatsAppMensagemAgro.objects.filter(pk=mid).first() if mid else None
    if not msg or (msg.tipo_midia or "") != "sticker" or msg.apagada:
        return False, "Escolha uma figurinha da conversa."
    estado = guardar_figurinha_da_mensagem(msg)
    if estado == "salva":
        return True, "Figurinha salva. Ela fica na gaveta para usar de novo."
    if estado == "ja":
        return True, "Essa figurinha já está na gaveta."
    return False, "Não deu para salvar essa figurinha."


def listar_figurinhas(limit: int = 60) -> list[dict]:
    lim = max(1, min(int(limit or 60), 80))
    rows = WhatsAppFigurinhaAgro.objects.order_by("-id")[:lim]
    return [
        {"id": int(r.pk), "url": f"/api/atendimento-whatsapp/figurinha/{int(r.pk)}/"}
        for r in rows
        if getattr(r.arquivo, "name", "")
    ]


def jid_eh_chat_privado(jid: str) -> bool:
    """Só conversa 1-a-1 — celular (@s.whatsapp.net) ou ID LID do Zap."""
    j = (jid or "").strip().lower()
    if any(x in j for x in ("@g.us", "@newsletter", "@broadcast")):
        return False
    num = jid_para_telefone(j)
    if not num:
        return False
    if j.endswith("@lid"):
        return 6 <= len(num) <= 22
    if not j.endswith("@s.whatsapp.net"):
        return False
    if num.startswith("120") and len(num) >= 15:
        return False
    if len(num) < 10 or len(num) > 13:
        return False
    return True


def telefone_para_jid(tel: str) -> str:
    d = re.sub(r"\D+", "", tel or "")
    if not d:
        return ""
    if d.startswith("55") and len(d) >= 12:
        pass
    elif len(d) in (10, 11):
        d = "55" + d
    elif len(d) < 10:
        return ""
    return f"{d}@s.whatsapp.net"


def _ts_envio_zapi(msg: dict):
    """Hora em que a mensagem foi enviada. Não é a hora em que o aviso chegou."""
    if not isinstance(msg, dict):
        return None
    meta = msg.get("metadata") if isinstance(msg.get("metadata"), dict) else {}
    for candidato in (
        msg.get("momment"),
        msg.get("moment"),
        meta.get("moment"),
        meta.get("momment"),
        msg.get("created"),
        msg.get("messageTimestamp"),
    ):
        if candidato in (None, "", 0, "0"):
            continue
        return candidato
    return None


def _ts_de_texto(ts) -> datetime | None:
    bruto = str(ts or "").strip()
    if not bruto or bruto.isdigit():
        return None
    iso = bruto[:-1] + "+00:00" if bruto.endswith("Z") else bruto
    try:
        quando = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if timezone.is_naive(quando):
        return timezone.make_aware(quando, dt_timezone.utc)
    return quando


def _ts_aware(ts) -> datetime:
    if isinstance(ts, datetime):
        if timezone.is_naive(ts):
            return timezone.make_aware(ts, dt_timezone.utc)
        return ts
    if ts in (None, "", 0, "0"):
        return timezone.now()
    lido = _ts_de_texto(ts)
    if lido is not None:
        return lido
    try:
        n = float(ts)
    except (TypeError, ValueError):
        return timezone.now()
    if n > 1e12:
        n = n / 1000.0
    try:
        return datetime.fromtimestamp(n, tz=dt_timezone.utc)
    except (OSError, OverflowError, ValueError):
        return timezone.now()


def obter_ponte() -> WhatsAppPonteEstadoAgro:
    obj, _ = WhatsAppPonteEstadoAgro.objects.get_or_create(chave=CHAVE_PONTE)
    return obj


def ponte_viva(estado: WhatsAppPonteEstadoAgro | None = None) -> bool:
    estado = estado or obter_ponte()
    hb = estado.heartbeat_em
    if not hb:
        return False
    return timezone.now() - hb <= timedelta(seconds=HEARTBEAT_OK_SEG)


def _evo_get(caminho: str) -> dict:
    url, _inst, key, _numero = evo_cfg()
    req = urllib.request.Request(url + caminho, headers={"apikey": key}, method="GET")
    with urllib.request.urlopen(req, timeout=8) as resp:
        corpo = resp.read().decode("utf-8", errors="replace")
    data = json.loads(corpo) if corpo else {}
    return data if isinstance(data, dict) else {}


def _qr_evolution(resp: dict) -> str:
    if not isinstance(resp, dict):
        return ""
    bruto = str(resp.get("base64") or "")
    if not bruto and isinstance(resp.get("qrcode"), dict):
        bruto = str(resp["qrcode"].get("base64") or "")
    if bruto and not bruto.startswith("data:"):
        bruto = "data:image/png;base64," + bruto
    return bruto[:200000]


_evo_tela: dict = {"em": 0.0, "payload": None, "state": "", "connect_em": 0.0, "puxou": False}


def _gravar_o_que_a_evolution_tem() -> int:
    """Só o que já está no banco da Evolution. Não pede histórico ao WhatsApp."""
    _url, inst, _key, _numero = evo_cfg()
    try:
        data = _evo_post(f"/chat/findMessages/{inst}", {"where": {}, "offset": 40, "page": 1})
    except Exception:
        return 0
    records = ((data.get("messages") or {}).get("records") or []) if isinstance(data, dict) else []
    n = 0
    for rec in records:
        if not isinstance(rec, dict):
            continue
        corpo = {
            "event": "messages.upsert",
            "instance": inst,
            "data": {
                "key": rec.get("key") or {},
                "message": rec.get("message") or {},
                "pushName": rec.get("pushName") or "",
                "messageTimestamp": rec.get("messageTimestamp"),
            },
        }
        for kwargs in entradas_de_evolution(corpo):
            kwargs["historico"] = True
            kwargs["buraco"] = True
            _m, err = processar_entrada(**kwargs)
            if _m is not None and err != "duplicada":
                n += 1
    return n


def _puxar_fila_em_fundo() -> None:
    from django.db import close_old_connections

    close_old_connections()
    try:
        _gravar_o_que_a_evolution_tem()
    except Exception:
        pass
    finally:
        close_old_connections()


def evo_tela() -> dict:
    """Estado para a tela. Com a sessão open não chama o QR."""
    import time

    agora = time.monotonic()
    if _evo_tela["payload"] and agora - float(_evo_tela["em"]) < 4:
        return _evo_tela["payload"]
    _url, inst, _key, numero = evo_cfg()
    try:
        estado = _evo_get(f"/instance/connectionState/{inst}")
    except Exception:
        payload = {
            "status": WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO,
            "conectada": False,
            "ponte_viva": False,
            "numero": "",
            "aviso": "Evolution desligada",
            "qr": "",
            "pairing_code": "",
            "heartbeat_em": "",
        }
        _evo_tela["payload"] = payload
        _evo_tela["em"] = agora
        _evo_tela["state"] = "off"
        return payload
    st = str((estado.get("instance") or {}).get("state") or "")
    qr = ""
    if st != "open":
        try:
            liga = _evo_get(f"/instance/connect/{inst}")
            if str((liga.get("instance") or {}).get("state") or "") == "open":
                st = "open"
            else:
                qr = _qr_evolution(liga)
        except Exception:
            qr = str((_evo_tela["payload"] or {}).get("qr") or "")
    if st == "open" and _evo_tela["state"] != "open":
        threading.Thread(target=_puxar_fila_em_fundo, daemon=True).start()
    _evo_tela["state"] = st
    if st == "open":
        payload = {
            "status": WhatsAppPonteEstadoAgro.STATUS_CONECTADO,
            "conectada": True,
            "ponte_viva": True,
            "numero": numero,
            "aviso": "",
            "qr": "",
            "pairing_code": "",
            "heartbeat_em": timezone.now().isoformat(),
        }
    else:
        payload = {
            "status": WhatsAppPonteEstadoAgro.STATUS_QR if qr else WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO,
            "conectada": False,
            "ponte_viva": True,
            "numero": "",
            "aviso": "Leia o QR nesta tela" if qr else "Ligando o Zap…",
            "qr": qr,
            "pairing_code": "",
            "heartbeat_em": timezone.now().isoformat(),
        }
    _evo_tela["payload"] = payload
    _evo_tela["em"] = agora
    return payload


def serializar_ponte(estado: WhatsAppPonteEstadoAgro | None = None) -> dict:
    estado = estado or obter_ponte()
    if zapi_modo_servico():
        return zapi_tela()
    if evo_ativo():
        return evo_tela()
    viva = ponte_viva(estado)
    status = estado.status if viva else WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO
    mostrar_qr = viva and status == WhatsAppPonteEstadoAgro.STATUS_QR and bool(estado.qr_data_url)
    return {
        "status": status,
        "conectada": viva and status == WhatsAppPonteEstadoAgro.STATUS_CONECTADO,
        "ponte_viva": viva,
        "numero": estado.numero or "",
        "aviso": estado.aviso or "",
        "qr": estado.qr_data_url if mostrar_qr else "",
        "pairing_code": (estado.pairing_code or "") if viva and status != WhatsAppPonteEstadoAgro.STATUS_CONECTADO else "",
        "heartbeat_em": estado.heartbeat_em.isoformat() if estado.heartbeat_em else "",
    }


def _marcar_ultima_saida(conv, *, direcao: str, ack: int, zerar_nao_lidas: bool) -> list[str]:
    """Lista: de quem foi a última e o tracinho. Resposta da loja zera o verde."""
    extras = dict(conv.extras) if isinstance(conv.extras, dict) else {}
    extras["ultima_direcao"] = (direcao or "")[:8]
    try:
        extras["ultima_ack"] = max(0, min(3, int(ack)))
    except (TypeError, ValueError):
        extras["ultima_ack"] = 0
    conv.extras = extras
    campos = ["extras"]
    if zerar_nao_lidas and int(conv.nao_lidas or 0):
        conv.nao_lidas = 0
        campos.append("nao_lidas")
    return campos


def _preview(texto: str) -> str:
    t = " ".join(str(texto or "").split())
    if len(t) > PREVIEW_MAX:
        return t[: PREVIEW_MAX - 1] + "…"
    return t


def _nota_em_conversa(c: WhatsAppConversaAgro) -> str:
    extras = getattr(c, "extras", None) or {}
    nota = str(extras.get("nota") or "").strip()
    quando = str(extras.get("nota_em") or "").strip()
    if not nota:
        return ""
    if quando:
        return quando[:40]
    aviso = (
        WhatsAppMensagemAgro.objects.filter(
            conversa_id=c.pk,
            direcao=WhatsAppMensagemAgro.DIRECAO_BOT,
            texto__startswith="Seu atendimento foi passado para a loja",
        )
        .order_by("-id")
        .values_list("criado_em", flat=True)
        .first()
    )
    quando = aviso.isoformat() if aviso else timezone.now().isoformat()
    from produtos.atendimento_whatsapp_recursos import salvar_conversa_extras

    salvar_conversa_extras(c, {"nota_em": quando})
    return quando[:40]


def serializar_conversa(c: WhatsAppConversaAgro) -> dict:
    ult = c.ultima_em
    try:
        ult_l = timezone.localtime(ult) if ult else None
    except Exception:
        ult_l = ult
    nao = int(c.nao_lidas or 0)
    if nao > 0:
        status = "nova"
    elif bool(c.aguardando_loja):
        status = "espera"
    else:
        status = "ok"
    return {
        "id": int(c.pk),
        "jid": c.jid,
        "telefone": c.telefone or "",
        "nome": c.nome or "",
        "loja": c.loja,
        "nao_lidas": nao,
        "aguardando_loja": bool(c.aguardando_loja),
        "status": status,
        "ultima_preview": c.ultima_preview or "",
        "ultima_direcao": str((getattr(c, "extras", None) or {}).get("ultima_direcao") or ""),
        "ultima_ack": int((getattr(c, "extras", None) or {}).get("ultima_ack") or 0),
        "ultima_em": ult.isoformat() if ult else "",
        "hora": _rotulo_lista(ult) if ult else "",
        "data": ult_l.strftime("%d/%m") if ult_l else "",
        "foto_url": _foto_url_local(c),
        "vip": bool((getattr(c, "extras", None) or {}).get("vip")),
        "nota": str((getattr(c, "extras", None) or {}).get("nota") or "")[:200],
        "nota_em": _nota_em_conversa(c),
        "tags": list((getattr(c, "extras", None) or {}).get("tags") or [])[:8],
        "arquivada": bool(getattr(c, "arquivada", False)),
        "arquivada_em": c.arquivada_em.isoformat() if getattr(c, "arquivada_em", None) else "",
        "arquivada_por": (getattr(c, "arquivada_por", None) or "")[:120],
        "digitando": _conversa_digitando(c),
        "msg_rev": int((getattr(c, "extras", None) or {}).get("msg_rev") or 0),
    }


def ficha_contato_conversa(conversa_id: int) -> tuple[dict | None, str]:
    """Dados do chat + cadastro Agro (quando o número casa)."""
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
    loja_lbl = {
        WhatsAppConversaAgro.LOJA_PENDENTE: "Fila",
        WhatsAppConversaAgro.LOJA_CENTRO: "Centro",
        WhatsAppConversaAgro.LOJA_VILA: "Vila Elias",
    }.get(conv.loja or "", conv.loja or "")
    ag = WhatsAppAgendaContatoAgro.objects.filter(jid=conv.jid).only("nome").first()
    if ag is None and (conv.jid_lid or ""):
        ag = WhatsAppAgendaContatoAgro.objects.filter(jid=conv.jid_lid).only("nome").first()
    cli = None
    varios = False
    if tel:
        cli, varios = _ficha_cadastro_por_telefone(tel)
    out = {
        "conversa_id": int(conv.pk),
        "nome": (conv.nome or "")[:120],
        "telefone": tel or (conv.telefone or ""),
        "jid": conv.jid or "",
        "loja": conv.loja or "",
        "loja_label": loja_lbl,
        "agenda_nome": ((ag.nome if ag else "") or "")[:120],
        "cadastro": None,
        "cadastro_varios": varios,
    }
    if cli is not None:
        out["cadastro"] = cli
    return out, ""


def _ficha_cadastro_por_telefone(tel: str) -> tuple[dict | None, bool]:
    """Cadastro da ficha. Um índice de 90s — não varre a tabela a cada clique."""
    import time

    agora = time.monotonic()
    cache = getattr(_ficha_cadastro_por_telefone, "_cache", None)
    if not (isinstance(cache, dict) and (agora - float(cache.get("t") or 0)) < 90.0):
        from produtos.models import ClienteAgro

        idx: dict[str, dict | str] = {}
        for cli in (
            ClienteAgro.objects.filter(ativo=True)
            .only("pk", "nome", "whatsapp", "cpf", "endereco", "cidade")
            .iterator()
        ):
            dig = re.sub(r"\D+", "", cli.whatsapp or "")
            if len(dig) < 10:
                continue
            rec = {
                "id": int(cli.pk),
                "nome": (cli.nome or "")[:200],
                "whatsapp": (cli.whatsapp or "")[:32],
                "cpf": (cli.cpf or "")[:14],
                "endereco": (cli.endereco or "")[:300],
                "cidade": (cli.cidade or "")[:120],
                "url": f"/clientes/{int(cli.pk)}/editar/",
            }
            chaves = [dig[-11:] if len(dig) >= 11 else dig]
            if len(dig) >= 10:
                chaves.append(dig[-10:])
            for key in chaves:
                prev = idx.get(key)
                if prev is None:
                    idx[key] = rec
                elif prev != "varios" and int(prev.get("id") or 0) != rec["id"]:
                    idx[key] = "varios"
        cache = {"t": agora, "idx": idx}
        _ficha_cadastro_por_telefone._cache = cache  # type: ignore[attr-defined]
    idx = cache.get("idx") or {}
    d = re.sub(r"\D+", "", tel or "")
    if len(d) < 10:
        return None, False
    chaves = []
    if len(d) >= 11:
        chaves.append(d[-11:])
    if len(d) >= 10:
        chaves.append(d[-10:])
    hit = None
    for key in chaves:
        val = idx.get(key)
        if val == "varios":
            return None, True
        if isinstance(val, dict):
            hit = val
            break
    if not hit:
        return None, False
    return dict(hit), False


def _cadastro_ficha_por_telefone(tel: str):
    """Nome do cliente pelo índice da ficha. Não lê a tabela inteira a cada mensagem."""
    cli, varios = _ficha_cadastro_por_telefone(tel)
    if varios:
        return "varios"
    return cli


def serializar_mensagem(m: WhatsAppMensagemAgro) -> dict:
    criado = m.criado_em
    try:
        criado_l = timezone.localtime(criado) if criado else None
    except Exception:
        criado_l = criado
    apagada = bool(getattr(m, "apagada", False))
    pode = (
        not apagada
        and m.direcao in (WhatsAppMensagemAgro.DIRECAO_OUT, WhatsAppMensagemAgro.DIRECAO_BOT)
        and (bool((m.wa_id or "").strip()) or bool(m.pendente_envio))
    )
    texto = "Mensagem apagada" if apagada else (m.texto or "")
    tipo = "" if apagada else (m.tipo_midia or "")
    if not apagada and tipo == "pix_copy" and PIX_COPY_SEP in texto:
        texto = texto.replace(PIX_COPY_SEP, "\n").strip()
    midia = ""
    # Não consulta o disco aqui. Cada exists() segurava o clique (até 120 por conversa).
    # Se o arquivo sumiu no deploy, a imagem/áudio falha e a tela troca o aviso.
    if not apagada and str(getattr(m.arquivo, "name", "") or ""):
        midia = f"/api/atendimento-whatsapp/midia/{int(m.pk)}/"
    midia_perdida = False
    try:
        ack_n = int(getattr(m, "ack", 0) or 0)
    except (TypeError, ValueError):
        ack_n = 0
    if bool(m.pendente_envio) and not apagada:
        ack_n = 0
    elif ack_n < 1 and not apagada and m.direcao in (
        WhatsAppMensagemAgro.DIRECAO_OUT,
        WhatsAppMensagemAgro.DIRECAO_BOT,
    ):
        ack_n = 1 if (m.wa_id or m.enviado_em) else 0
    reacoes = []
    raw_re = getattr(m, "reacoes", None) or []
    if isinstance(raw_re, list):
        for r in raw_re[:12]:
            if not isinstance(r, dict):
                continue
            em = str(r.get("emoji") or "").strip()[:8]
            if not em:
                continue
            reacoes.append({"emoji": em, "from_me": bool(r.get("from_me"))})
    return {
        "id": int(m.pk),
        "conversa_id": int(m.conversa_id),
        "direcao": m.direcao,
        "texto": texto,
        "autor": m.autor_nome or "",
        "pendente": bool(m.pendente_envio) and not apagada,
        "hora": criado_l.strftime("%H:%M") if criado_l else "",
        "data": criado_l.strftime("%d/%m") if criado_l else "",
        "data_label": _rotulo_dia(criado_l) if criado_l else "",
        "criado_em": criado.isoformat() if criado else "",
        "tipo_midia": "" if tipo == "pix_copy" else tipo,
        "midia_url": midia,
        "midia_perdida": midia_perdida,
        "apagada": apagada,
        "pode_apagar": pode,
        "wa_id": (m.wa_id or "")[:80],
        "ack": ack_n,
        "erro": "" if apagada else (getattr(m, "erro_envio", None) or "")[:180],
        "reply_wa_id": (getattr(m, "reply_wa_id", None) or "")[:80],
        "reply_texto": (getattr(m, "reply_texto", None) or "")[:200],
        "reply_midia_url": _url_previa_citacao(m),
        "reacoes": reacoes,
    }


def _url_previa_citacao(m: WhatsAppMensagemAgro) -> str:
    wid = (getattr(m, "reply_wa_id", None) or "").strip()
    if not wid or bool(getattr(m, "apagada", False)):
        return ""
    alvo = (
        WhatsAppMensagemAgro.objects.filter(conversa_id=m.conversa_id, wa_id=wid)
        .exclude(tipo_midia="reaction")
        .first()
    )
    if alvo and str(getattr(alvo.arquivo, "name", "") or "") and (alvo.tipo_midia or "") in (
        "image",
        "sticker",
    ):
        return f"/api/atendimento-whatsapp/midia/{int(alvo.pk)}/"
    st = WhatsAppStatusAgro.objects.filter(wa_id=wid).first()
    if st and str(getattr(st.arquivo, "name", "") or ""):
        return f"/api/atendimento-whatsapp/status/midia/{int(st.pk)}/"
    return ""


def _guardar_previa_status_citado(
    *,
    reply_wa_id: str,
    reply_de_status: bool,
    reply_midia_b64: str,
    reply_mime: str,
    reply_tipo_midia: str,
    jid: str,
) -> None:
    if not reply_de_status:
        return
    wa = (reply_wa_id or "").strip()[:80]
    b64 = (reply_midia_b64 or "").strip()
    if not wa or not b64:
        return
    if WhatsAppStatusAgro.objects.filter(wa_id=wa).exclude(arquivo="").exists():
        return
    tipo = (reply_tipo_midia or "image").strip().lower()[:16] or "image"
    if tipo not in ("image", "sticker", "video"):
        tipo = "image"
    agora = timezone.now()
    st = WhatsAppStatusAgro.objects.filter(wa_id=wa).first()
    if st is None:
        st = WhatsAppStatusAgro(
            autor_jid="preview-citacao",
            wa_id=wa,
            texto="",
            tipo_midia=tipo,
            criado_em=agora,
            expira_em=agora + timedelta(hours=24),
        )
    err = anexar_midia(st, tipo_midia=tipo, midia_b64=b64, mime=reply_mime or "")  # type: ignore[arg-type]
    if err:
        return
    st.tipo_midia = tipo
    st.save()


def _preencher_nomes_da_tela(rows: list) -> None:
    """Só os chats desta tela. Não varre o histórico inteiro (isso não terminava e o número ficava)."""
    cfg = None
    try:
        from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve

        cfg = carregar_bot_leve()
    except Exception:
        cfg = {}
    precisa = []
    for conv in rows:
        tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
        if (
            not (conv.nome or "").strip()
            or _nome_parece_telefone(conv.nome, tel)
            or _nome_e_da_loja(conv.nome, cfg)
        ):
            precisa.append(conv)
    if not precisa:
        return
    try:
        mapa = _nomes_conhecidos_por_conversa(precisa, cfg)
    except Exception:
        return
    for conv in precisa:
        novo = mapa.get(int(conv.pk)) or ""
        if not novo or novo == (conv.nome or ""):
            continue
        conv.nome = novo[:120]
        try:
            conv.save(update_fields=["nome"])
        except Exception:
            continue


def listar_conversas(*, loja: str, limit: int = 80, offset: int = 0) -> list[dict]:
    loja_n = (loja or "").strip().lower()
    lim = max(1, min(int(limit or 80), 200))
    espera = loja_n in ("espera", "esperando")
    if espera:
        relogio = RelogioAtendimento()
        rows = pagina_fila(relogio, max(0, offset), lim)
    elif loja_n in ("arquivadas", "resolvidas", "arquivo"):
        qs = WhatsAppConversaAgro.objects.filter(arquivada=True).order_by("-arquivada_em", "-ultima_em", "-id")
    else:
        qs = WhatsAppConversaAgro.objects.filter(arquivada=False)
        if loja_n == WhatsAppConversaAgro.LOJA_CENTRO:
            qs = qs.filter(
                Q(loja=WhatsAppConversaAgro.LOJA_CENTRO)
                | Q(loja=WhatsAppConversaAgro.LOJA_PENDENTE)
                | Q(loja="")
            )
        elif loja_n in (
            WhatsAppConversaAgro.LOJA_PENDENTE,
            WhatsAppConversaAgro.LOJA_VILA,
        ):
            qs = qs.filter(loja=loja_n)
        qs = qs.order_by("-ultima_em", "-id")
    if not espera:
        rows = list(qs[:lim])
    _preencher_nomes_da_tela(rows)
    dados = [serializar_conversa(c) for c in rows]
    if espera:
        for c, item in zip(rows, dados):
            item["espera_seg"] = int(relogio.segundos(c.loja, c.inicio_fila))
            item["tempo_comercial"] = relogio.comercial
            item["tempo_pausado"] = relogio.comercial and not relogio.aberto(c.loja)
    return dados


def listar_mensagens(*, conversa_id: int, after_id: int = 0, limit: int = 120) -> list[dict]:
    lim = max(1, min(int(limit or 120), 300))
    qs = (
        WhatsAppMensagemAgro.objects.filter(conversa_id=int(conversa_id))
        .exclude(tipo_midia="reaction")
        .exclude(tipo_midia="recado", apagada=True)
    )
    if WhatsAppConversaAgro.objects.filter(pk=int(conversa_id), arquivada=True).exists():
        qs = qs.exclude(tipo_midia="recado")
    aid = int(after_id or 0)
    if aid > 0:
        qs = qs.filter(id__gt=aid).order_by("id")[:lim]
        return [serializar_mensagem(m) for m in qs]
    # Índice é (conversa, id). Ordenar por data não usa esse índice e a abertura espera.
    ids = list(qs.order_by("-id").values_list("id", flat=True)[:lim])
    if not ids:
        return []
    rows = list(WhatsAppMensagemAgro.objects.filter(id__in=ids).order_by("id"))
    return [serializar_mensagem(m) for m in rows]


_DIAS_SEMANA = ("Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado", "Domingo")


def _quando_local(dt):
    if not dt:
        return None, None
    try:
        local = timezone.localtime(dt)
    except Exception:
        local = dt
    try:
        hoje = timezone.localdate()
    except Exception:
        hoje = local.date() if hasattr(local, "date") else None
    if hoje is None or not hasattr(local, "date"):
        return None, None
    return local, hoje


def _rotulo_dia(dt) -> str:
    """Separador do chat: Hoje, Ontem, dia da semana nesta semana, senão dd/mm/aa."""
    local, hoje = _quando_local(dt)
    if not local:
        return ""
    d = local.date()
    if d == hoje:
        return "Hoje"
    if d == hoje - timedelta(days=1):
        return "Ontem"
    if d.isocalendar()[:2] == hoje.isocalendar()[:2]:
        return _DIAS_SEMANA[d.weekday()]
    return d.strftime("%d/%m/%y")


def _rotulo_lista(dt) -> str:
    """Lista: hora se for hoje, Ontem, dia da semana nesta semana, senão dd/mm/aa."""
    local, hoje = _quando_local(dt)
    if not local:
        return ""
    d = local.date()
    if d == hoje:
        return local.strftime("%H:%M")
    if d == hoje - timedelta(days=1):
        return "Ontem"
    if d.isocalendar()[:2] == hoje.isocalendar()[:2]:
        return _DIAS_SEMANA[d.weekday()]
    return d.strftime("%d/%m/%y")


def _conversa_digitando(c: WhatsAppConversaAgro) -> bool:
    extras = getattr(c, "extras", None) or {}
    raw = str(extras.get("typing_ate") or "").strip()
    if not raw:
        return False
    try:
        from django.utils.dateparse import parse_datetime

        ate = parse_datetime(raw)
        if ate is None:
            return False
        if timezone.is_naive(ate):
            ate = timezone.make_aware(ate, timezone.get_current_timezone())
        return ate > timezone.now()
    except Exception:
        return False


def marcar_digitando(*, jid: str = "", telefone: str = "", jid_lid: str = "", ativo: bool = True) -> bool:
    """Ponte avisa que o cliente está digitando (presença composing)."""
    lid = _jid_lid(jid_lid) or _jid_lid(jid)
    tel = _telefone_real(telefone) or _telefone_real(jid)
    phone_jid = telefone_para_jid(tel) if tel else ""
    jid_n = (phone_jid or (jid or "").strip())[:80]
    conv = None
    for j in (phone_jid, lid, jid_n):
        if not j:
            continue
        conv = WhatsAppConversaAgro.objects.filter(jid=j).first()
        if conv:
            break
    if conv is None and lid:
        conv = WhatsAppConversaAgro.objects.filter(jid_lid=lid).first()
    if conv is None and tel:
        conv = WhatsAppConversaAgro.objects.filter(telefone=tel).first()
    if conv is None:
        return False
    extras = dict(getattr(conv, "extras", None) or {})
    if ativo:
        extras["typing_ate"] = (timezone.now() + timedelta(seconds=6)).isoformat()
    else:
        extras.pop("typing_ate", None)
    conv.extras = extras
    conv.save(update_fields=["extras"])
    return True


def _bump_msg_rev(conv: WhatsAppConversaAgro | None) -> None:
    if conv is None:
        return
    try:
        extras = dict(getattr(conv, "extras", None) or {})
        extras["msg_rev"] = int(timezone.now().timestamp())
        conv.extras = extras
        conv.save(update_fields=["extras"])
    except Exception:
        pass


def aplicar_ack_wa(*, wa_id: str, ack: int) -> bool:
    """Atualiza ✓ / ✓✓ a partir do recibo Baileys (messages.update)."""
    wid = (wa_id or "").strip()[:80]
    if not wid:
        return False
    try:
        nivel = max(0, min(3, int(ack)))
    except (TypeError, ValueError):
        return False
    m = WhatsAppMensagemAgro.objects.filter(wa_id=wid).select_related("conversa").first()
    if m is None:
        return False
    atual = int(getattr(m, "ack", 0) or 0)
    if nivel <= atual:
        return False
    m.ack = nivel
    m.save(update_fields=["ack"])
    conv = m.conversa
    ultima = (
        WhatsAppMensagemAgro.objects.filter(conversa=conv, apagada=False)
        .order_by("-id")
        .values_list("id", flat=True)
        .first()
    )
    if ultima and int(ultima) == int(m.pk):
        campos = _marcar_ultima_saida(conv, direcao=m.direcao, ack=nivel, zerar_nao_lidas=False)
        conv.save(update_fields=campos)
    _bump_msg_rev(conv)
    return True


def aplicar_reacao_wa(
    *,
    target_wa_id: str,
    emoji: str,
    from_me: bool = False,
    jid: str = "",
    telefone: str = "",
    jid_lid: str = "",
    target_ids=None,
) -> WhatsAppMensagemAgro | None:
    """Grava reação no alvo (entrada do cliente ou eco). Não cria bolha."""
    ids = _ids_reacao(target_wa_id, *(target_ids or []))
    if not ids:
        return None
    m = achar_mensagem_por_wa_ids(ids)
    if m is None:
        return None
    em = str(emoji or "").strip()[:8]
    lista = [r for r in (m.reacoes or []) if isinstance(r, dict)]
    lista = [r for r in lista if bool(r.get("from_me")) != bool(from_me)]
    if em:
        lista.append({"emoji": em, "from_me": bool(from_me)})
    m.reacoes = lista[:12]
    m.save(update_fields=["reacoes"])
    _bump_msg_rev(m.conversa)
    return m


def reagir_loja(*, mensagem_id: int, emoji: str, autor: str = "") -> tuple[WhatsAppMensagemAgro | None, str]:
    """Loja reage a uma mensagem (fila tipo reaction para a ponte)."""
    try:
        mid = int(mensagem_id)
    except (TypeError, ValueError):
        return None, "Mensagem inválida."
    try:
        alvo = WhatsAppMensagemAgro.objects.select_related("conversa").get(pk=mid)
    except WhatsAppMensagemAgro.DoesNotExist:
        return None, "Mensagem não encontrada."
    wid = (alvo.wa_id or "").strip()
    if not wid:
        return None, "Aguarde o envio antes de reagir."
    em = str(emoji or "").strip()[:8]
    aplicar_reacao_wa(target_wa_id=wid, emoji=em, from_me=True)
    # Remove reações pendentes anteriores deste alvo
    WhatsAppMensagemAgro.objects.filter(
        conversa_id=alvo.conversa_id,
        tipo_midia="reaction",
        reply_wa_id=wid,
        pendente_envio=True,
    ).update(pendente_envio=False, liberar_envio_em=None, erro_envio="substituída")
    m = _enfileirar_saida(
        alvo.conversa,
        em or " ",
        direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
        autor=autor,
        tipo_midia="reaction",
        reply_wa_id=wid,
        reply_texto=(alvo.texto or "")[:200],
        atualizar_preview=False,
    )
    return alvo, ""


def contar_nao_lidas() -> dict:
    from django.db.models import Sum

    base = (
        WhatsAppConversaAgro.objects.filter(arquivada=False)
        .values("loja")
        .annotate(n=Sum("nao_lidas"))
    )
    out = {
        WhatsAppConversaAgro.LOJA_PENDENTE: 0,
        WhatsAppConversaAgro.LOJA_CENTRO: 0,
        WhatsAppConversaAgro.LOJA_VILA: 0,
        "arquivadas": 0,
    }
    for row in base:
        k = row.get("loja") or ""
        if k in out:
            out[k] = int(row.get("n") or 0)
    out["arquivadas"] = int(WhatsAppConversaAgro.objects.filter(arquivada=True).count())
    return out


def contar_esperando(cfg=None) -> dict:
    return contar_fila(cfg)


def _enfileirar_saida(
    conversa: WhatsAppConversaAgro,
    texto: str,
    *,
    direcao: str,
    autor: str = "",
    delay_seg: int = 0,
    tipo_midia: str = "",
    midia_raw: bytes | None = None,
    mime: str = "",
    nome_arquivo: str = "",
    reply_wa_id: str = "",
    reply_texto: str = "",
    atualizar_preview: bool = True,
    teto_midia: int = MAX_SAIDA_MIDIA_BYTES,
    ja_enviado: bool = False,
    wa_id: str = "",
    agendar_zapi: bool | None = None,
) -> WhatsAppMensagemAgro:
    agora = timezone.now()
    liberar = None
    try:
        d = int(delay_seg or 0)
    except (TypeError, ValueError):
        d = 0
    if d > 0 and not ja_enviado:
        liberar = agora + timedelta(seconds=d)
    wid = (wa_id or "").strip()[:80]
    m = WhatsAppMensagemAgro(
        conversa=conversa,
        direcao=direcao,
        texto=texto[:TEXTO_MAX],
        pendente_envio=not ja_enviado,
        autor_nome=(autor or "")[:120],
        liberar_envio_em=liberar,
        enviado_em=agora if ja_enviado else None,
        wa_id=wid,
        tipo_midia=(tipo_midia or "")[:16],
        reply_wa_id=(reply_wa_id or "")[:80],
        reply_texto=(reply_texto or "")[:200],
        ack=1 if ja_enviado else 0,
    )
    if midia_raw:
        anexar_midia(
            m,
            tipo_midia=tipo_midia,
            midia_raw=midia_raw,
            mime=mime,
            nome_arquivo=nome_arquivo,
            teto=teto_midia,
        )
    from django.db import IntegrityError

    try:
        m.save()
    except IntegrityError:
        if not ja_enviado or not m.wa_id:
            raise
        m.wa_id = ""
        m.save()
    if (tipo_midia or "").strip().lower() == "audio" and getattr(m.arquivo, "name", ""):
        from produtos.atendimento_whatsapp_audio_texto import agendar_transcricao, deve_transcrever
        from produtos.atendimento_whatsapp_bot_config import carregar_bot
        from produtos.atendimento_whatsapp_recursos import recurso_on

        if deve_transcrever(
            ligado=recurso_on(carregar_bot(), "feat_audio_texto"),
            historico=False,
            tipo="audio",
            tem_arquivo=True,
        ):
            agendar_transcricao(m.pk)
    ack_lista = 1 if ja_enviado else 0
    if atualizar_preview and (tipo_midia or "").strip().lower() != "reaction":
        prev_txt = m.texto if (tipo_midia or "").strip().lower() == "audio" and (m.texto or "").strip() else texto
        if (tipo_midia or "").strip().lower() == "pix_copy" and PIX_COPY_SEP in texto:
            prev_txt = texto.replace(PIX_COPY_SEP, " ").strip()
        conversa.ultima_preview = _preview(prev_txt)
        conversa.ultima_em = agora
        campos = ["ultima_preview", "ultima_em"]
        if direcao == WhatsAppMensagemAgro.DIRECAO_OUT:
            if ja_enviado:
                conversa.aguardando_loja = False
                campos.append("aguardando_loja")
            campos.extend(
                _marcar_ultima_saida(conversa, direcao=direcao, ack=ack_lista, zerar_nao_lidas=True)
            )
        elif direcao == WhatsAppMensagemAgro.DIRECAO_BOT:
            campos.extend(
                _marcar_ultima_saida(conversa, direcao=direcao, ack=ack_lista, zerar_nao_lidas=True)
            )
        else:
            campos.extend(
                _marcar_ultima_saida(conversa, direcao=direcao, ack=ack_lista, zerar_nao_lidas=False)
            )
        conversa.save(update_fields=campos)
    elif (
        direcao == WhatsAppMensagemAgro.DIRECAO_OUT
        and (tipo_midia or "").strip().lower() != "reaction"
        and ja_enviado
    ):
        conversa.aguardando_loja = False
        conversa.save(update_fields=["aguardando_loja"])
    if not ja_enviado:
        if agendar_zapi is None:
            agendar_zapi = True
        if agendar_zapi and zapi_modo_servico():
            _agendar_envio_zapi(m)
        elif evo_ativo():
            _agendar_envio_evolution(m)
    return m


def responder_bot(
    conversa: WhatsAppConversaAgro,
    texto: str,
    *,
    delay_seg: int = 0,
    ja_enviado: bool = False,
    wa_id: str = "",
) -> WhatsAppMensagemAgro:
    return _enfileirar_saida(
        conversa,
        texto,
        direcao=WhatsAppMensagemAgro.DIRECAO_BOT,
        autor="Bot",
        delay_seg=delay_seg,
        ja_enviado=ja_enviado,
        wa_id=wa_id,
    )


def _jid_lid(s: str) -> str:
    j = (s or "").strip().lower()
    return j[:80] if j.endswith("@lid") else ""


def _nome_chave(s: str) -> str:
    t = _sem_acento(s or "").casefold()
    t = re.sub(r"[^a-z0-9 ]+", " ", t)
    return " ".join(t.split())


def _nomes_casam(a: str, b: str) -> bool:
    if not a or not b or min(len(a), len(b)) < 8:
        return False
    return a == b or a.startswith(b + " ") or b.startswith(a + " ")


def _mapa_lid_disco() -> dict:
    p = Path(getattr(settings, "BASE_DIR", ".")) / "whatsapp_atendimento" / "lid_map.json"
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return data if isinstance(data, dict) else {}


def _telefone_cadastro_por_nome(nome: str) -> str:
    chave = _nome_chave(nome)
    if len(chave) < 8:
        return ""
    hits = []
    for cli in ClienteAgro.objects.filter(ativo=True).only("nome", "whatsapp"):
        if _nomes_casam(chave, _nome_chave(cli.nome)):
            hits.append(cli)
            if len(hits) > 1:
                return ""
    if len(hits) != 1:
        return ""
    return _telefone_real(hits[0].whatsapp)


def _telefone_mesmo(a: str, b: str) -> bool:
    x, y = _telefone_real(a), _telefone_real(b)
    if not x or not y:
        return False
    return x == y or x[-11:] == y[-11:]


@transaction.atomic
def juntar_conversas_lid_orfas() -> int:
    """Junta chat @lid com o telefone só quando o mapa do PC confirma o par."""
    return aplicar_mapa_lid(_mapa_lid_disco())


def _melhor_conversa(cands: list[WhatsAppConversaAgro]) -> WhatsAppConversaAgro:
    for c in cands:
        if str(c.jid or "").endswith("@s.whatsapp.net"):
            return c
    return cands[0]


def _fundir_conversas(manter: WhatsAppConversaAgro, sobra: WhatsAppConversaAgro) -> WhatsAppConversaAgro:
    if manter.pk == sobra.pk:
        return manter
    if str(sobra.jid or "").endswith("@s.whatsapp.net") and not str(manter.jid or "").endswith(
        "@s.whatsapp.net"
    ):
        manter, sobra = sobra, manter
    WhatsAppMensagemAgro.objects.filter(conversa=sobra).update(conversa=manter)
    if not (manter.nome or "").strip() and (sobra.nome or "").strip():
        manter.nome = sobra.nome
    if sobra.nao_lidas:
        manter.nao_lidas = int(manter.nao_lidas or 0) + int(sobra.nao_lidas or 0)
    if sobra.aguardando_loja:
        manter.aguardando_loja = True
    if sobra.ultima_em and (not manter.ultima_em or sobra.ultima_em > manter.ultima_em):
        manter.ultima_em = sobra.ultima_em
        manter.ultima_preview = sobra.ultima_preview or manter.ultima_preview
        manter.aguardando_loja = bool(sobra.aguardando_loja)
    if manter.loja == WhatsAppConversaAgro.LOJA_PENDENTE and sobra.loja != WhatsAppConversaAgro.LOJA_PENDENTE:
        manter.loja = sobra.loja
    if not (manter.telefone or "").strip() and (sobra.telefone or "").strip():
        manter.telefone = sobra.telefone
    lid_m = (manter.jid_lid or "") or _jid_lid(manter.jid)
    lid_s = (sobra.jid_lid or "") or _jid_lid(sobra.jid)
    sobra.jid_lid = None
    sobra.save(update_fields=["jid_lid"])
    manter.jid_lid = lid_m or lid_s or None
    manter.save()
    sobra.delete()
    return manter


def _achar_conversa(
    *, jid_n: str, telefone: str = "", nome: str = "", jid_lid: str = ""
) -> WhatsAppConversaAgro | None:
    tel = _telefone_real(telefone) or _telefone_real(jid_n)
    phone_jid = telefone_para_jid(tel) if tel else ""
    lid = _jid_lid(jid_lid) or _jid_lid(jid_n)
    canon = (phone_jid or lid or jid_n)[:80]
    candidatos = []
    seen: set[int] = set()

    def _add(hit: WhatsAppConversaAgro | None) -> None:
        if hit and hit.pk not in seen:
            candidatos.append(hit)
            seen.add(hit.pk)

    qs = WhatsAppConversaAgro.objects.select_for_update()
    for j in (phone_jid, lid, jid_n, canon):
        if j:
            _add(qs.filter(jid=j).first())
    if lid:
        _add(qs.filter(jid_lid=lid).first())
    if tel:
        tels = {tel}
        if len(tel) >= 11:
            tels.add(tel[-11:])
        if tel.startswith("55") and len(tel) >= 12:
            tels.add(tel[2:])
        for extra in qs.filter(telefone__in=list(tels)):
            _add(extra)
    if candidatos:
        base = _melhor_conversa(candidatos)
        for extra in candidatos:
            if extra.pk != base.pk:
                base = _fundir_conversas(base, extra)
        campos = []
        if phone_jid and base.jid != phone_jid:
            outro = qs.filter(jid=phone_jid).exclude(pk=base.pk).first()
            if outro:
                return _fundir_conversas(outro, base)
            base.jid = phone_jid
            campos.append("jid")
        if tel and base.telefone != tel:
            base.telefone = tel[:32]
            campos.append("telefone")
        if lid and (base.jid_lid or "") != lid:
            outro_lid = qs.filter(jid_lid=lid).exclude(pk=base.pk).first()
            if outro_lid:
                return _fundir_conversas(base, outro_lid)
            base.jid_lid = lid
            campos.append("jid_lid")
        if _nome_e_da_loja(nome, None):
            nome = ""
        if _nome_e_da_loja(base.nome, None):
            base.nome = ""
            campos.append("nome")
        if nome and (not base.nome or _nome_parece_telefone(base.nome, base.telefone)):
            base.nome = nome[:120]
            campos.append("nome")
        if campos:
            base.save(update_fields=campos)
        return base
    return None


def _achar_ou_criar_conversa(
    *, jid_n: str, telefone: str = "", nome: str = "", jid_lid: str = ""
) -> WhatsAppConversaAgro:
    tel = _telefone_real(telefone) or _telefone_real(jid_n)
    phone_jid = telefone_para_jid(tel) if tel else ""
    lid = _jid_lid(jid_lid) or _jid_lid(jid_n)
    canon = (phone_jid or lid or jid_n)[:80]
    hit = _achar_conversa(jid_n=jid_n, telefone=telefone, nome=nome, jid_lid=jid_lid)
    if hit is not None:
        return hit
    conv, _criada = WhatsAppConversaAgro.objects.select_for_update().get_or_create(
        jid=canon,
        defaults={
            "telefone": (tel or "")[:32],
            "nome": (nome or "")[:120],
            "jid_lid": lid or None,
        },
    )
    campos = []
    if tel and not conv.telefone:
        conv.telefone = tel[:32]
        campos.append("telefone")
    if lid and not conv.jid_lid:
        conv.jid_lid = lid
        campos.append("jid_lid")
    if campos:
        conv.save(update_fields=campos)
    return conv


@transaction.atomic
def aplicar_mapa_lid(pares: dict) -> int:
    """Recebe { 'xxx@lid': '5513...@s.whatsapp.net' } e junta os chats já existentes."""
    if not isinstance(pares, dict):
        return 0
    n = 0
    for lid_raw, phone_raw in pares.items():
        lid = _jid_lid(str(lid_raw or ""))
        tel = _telefone_real(str(phone_raw or ""))
        if not lid or not tel:
            continue
        hit = _achar_conversa(jid_n=telefone_para_jid(tel), telefone=tel, jid_lid=lid)
        if hit is None:
            continue
        _achar_ou_criar_conversa(jid_n=telefone_para_jid(tel), telefone=tel, jid_lid=lid)
        n += 1
    return n


def _rotulo_loja_cfg(cfg: dict | None, loja: str) -> str:
    c = cfg or {}
    loja_n = (loja or "").strip().lower()
    if loja_n == str(c.get("loja2_id") or WhatsAppConversaAgro.LOJA_VILA).strip().lower():
        return str(c.get("loja2_rotulo") or "Vila Elias").strip() or "Vila Elias"
    if loja_n == str(c.get("loja1_id") or WhatsAppConversaAgro.LOJA_CENTRO).strip().lower():
        return str(c.get("loja1_rotulo") or "Centro").strip() or "Centro"
    if loja_n == WhatsAppConversaAgro.LOJA_PENDENTE:
        return "Fila"
    return ""


def _preencher_msg_bot(txt: str, cfg: dict, conv: WhatsAppConversaAgro | None = None) -> str:
    empresa = str((cfg or {}).get("nome_empresa") or "")
    nome = ((conv.nome if conv else "") or "").strip()
    tel = _telefone_real(conv.telefone) if conv else ""
    if nome and _nome_parece_telefone(nome, tel):
        nome = ""
    agora = timezone.localtime()
    loja_lbl = _rotulo_loja_cfg(cfg, conv.loja if conv else "")
    t = str(txt or "")
    t = t.replace("{empresa}", empresa)
    t = t.replace("{cliente}", nome or "cliente")
    t = t.replace("{nome}", nome or "cliente")
    t = t.replace("{hora}", agora.strftime("%H:%M"))
    t = t.replace("{loja}", loja_lbl)
    return t[:TEXTO_MAX]


def texto_pede_digitar_loja(texto: str, cfg: dict, conversa: WhatsAppConversaAgro | None = None) -> bool:
    """O menu que pede 1 ou 2, inclusive o texto editado no bot."""
    t = (texto or "").strip()
    if not t:
        return False
    menu = str((cfg or {}).get("msg_menu") or MSG_MENU)
    from produtos.atendimento_whatsapp_recursos import recurso_on

    if recurso_on(cfg or {}, "feat_menu_curto"):
        menu += str((cfg or {}).get("msg_menu_curto_extra") or "")
    pedir = str((cfg or {}).get("msg_pedir_de_novo") or MSG_PEDIR_DE_NOVO)
    prontos = {
        _preencher_msg_bot(menu, cfg or {}, conversa).strip(),
        _preencher_msg_bot(pedir, cfg or {}, conversa).strip(),
        _preencher_msg_bot(MSG_MENU, cfg or {}, conversa).strip(),
        _preencher_msg_bot(MSG_PEDIR_DE_NOVO, cfg or {}, conversa).strip(),
    }
    return t in prontos


def _fone_menu(conversa: WhatsAppConversaAgro) -> str:
    fone = _telefone_zapi(getattr(conversa, "telefone", "") or "")
    if fone:
        return fone
    jid = str(getattr(conversa, "jid", "") or "")
    if jid.endswith("@s.whatsapp.net"):
        return _telefone_zapi(jid.split("@")[0])
    return ""


def _enviar_menu_botoes_ou_texto(
    conversa: WhatsAppConversaAgro,
    texto_antigo: str,
    delay_seg: int,
    cfg: dict | None = None,
) -> None:
    """Botões Centro e Vila. Sem config ou se a Z-API recusar, fica o texto de 1 e 2."""
    legenda = _preencher_msg_bot(texto_botoes_loja(cfg), cfg or {}, conversa)
    if zapi_ativo():
        fone = _fone_menu(conversa)
        out = {"ok": False}
        if fone:
            try:
                out = enviar_botoes_loja(fone, legenda)
            except Exception:
                out = {"ok": False}
        if out.get("ok"):
            responder_bot(
                conversa,
                legenda,
                ja_enviado=True,
                wa_id=str(out.get("message_id") or ""),
            )
            return
    responder_bot(conversa, texto_antigo, delay_seg=delay_seg)


def _enviar_lote_bot(conversa: WhatsAppConversaAgro, textos: list[str], cfg: dict) -> None:
    from produtos.atendimento_whatsapp_bot_config import delays_bot

    msgs = [str(x).strip() for x in textos if str(x or "").strip()]
    if not msgs:
        return
    ds = delays_bot(cfg, len(msgs))
    for i, txt in enumerate(msgs):
        t = _preencher_msg_bot(txt, cfg, conversa)
        atraso = ds[i] if i < len(ds) else 0
        if texto_pede_digitar_loja(t, cfg, conversa):
            _enviar_menu_botoes_ou_texto(conversa, t, atraso, cfg)
        else:
            responder_bot(conversa, t, delay_seg=atraso)


def _texto_eh_so_midia(texto: str, tipo_midia: str) -> bool:
    tipo = (tipo_midia or "").strip().lower()
    if tipo not in ("image", "audio", "sticker", "video", "document"):
        return False
    t = (texto or "").strip().lower()
    return t in ("", "[imagem]", "[áudio]", "[audio]", "[figurinha]", "[vídeo]", "[video]", "[arquivo]")


def _pode_aviso_fora(conv: WhatsAppConversaAgro, cfg: dict, *, texto: str = "", tipo_midia: str = "") -> bool:
    from produtos.atendimento_whatsapp_bot_config import cfg_flag

    if not cfg_flag(cfg, "aviso_fora_ligado"):
        return False
    if cfg_flag(cfg, "aviso_fora_so_texto") and _texto_eh_so_midia(texto, tipo_midia):
        return False
    last = conv.aviso_fora_em
    if cfg_flag(cfg, "aviso_fora_uma_vez") and last:
        return False
    try:
        mins = max(0, min(1440, int(cfg.get("aviso_fora_minutos") or 0)))
    except (TypeError, ValueError):
        mins = 60
    if mins > 0 and last and timezone.now() - last < timedelta(minutes=mins):
        return False
    return True


def _centro_se_resposta_fora(conv: WhatsAppConversaAgro) -> bool:
    """Celular ou WhatsApp oficial: só quem ainda não tem loja vai para o Centro."""
    if conv.loja != WhatsAppConversaAgro.LOJA_PENDENTE:
        return False
    conv.loja = WhatsAppConversaAgro.LOJA_CENTRO
    return True


def textos_saudacao_ou_menu(*, tem_loja: bool, saudacao: str, menu: str) -> list[str]:
    """Quem já tem loja recebe só a saudação. Quem não tem recebe só o menu."""
    if tem_loja:
        texto = str(saudacao or "").strip()
    else:
        texto = str(menu or "").strip()
    return [texto] if texto else []


def _acrescentar_confirma_loja(
    lote: list,
    *,
    fechada: bool,
    ok: str,
    ausencia: str = "",
    ausencia_ligada: bool = False,
) -> None:
    """Loja fechada: não manda o «Certo, como posso ajudar». Aberta: manda."""
    if fechada:
        return
    texto = str(ok or "").strip()
    if texto:
        lote.append(texto)
    if ausencia_ligada:
        extra = str(ausencia or "").strip()
        if extra:
            lote.append(extra)


def _loja_para_aviso(conv: WhatsAppConversaAgro, texto: str, cfg: dict) -> str:
    """Loja desta conversa. Sem escolha, vazio — o aviso especial não sai no escuro."""
    from produtos.atendimento_whatsapp_bot_config import cfg_flag

    atual = (getattr(conv, "loja", "") or "").strip().lower()
    if atual in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return atual
    if not cfg_flag(cfg, "separar_lojas"):
        return WhatsAppConversaAgro.LOJA_CENTRO
    escolha = interpretar_loja(texto, cfg)
    if escolha in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return escolha
    return ""


def _pode_limpar_aviso_fora(cfg: dict, loja: str, agora) -> bool:
    from produtos.atendimento_whatsapp_bot_config import cfg_flag, loja_aberta_com_escolha

    if not cfg_flag(cfg, "horario_ativo"):
        return True
    if loja in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return loja_aberta_com_escolha(cfg, loja, agora)
    return loja_aberta_com_escolha(cfg, "centro", agora) or loja_aberta_com_escolha(
        cfg, "vila", agora
    )


@transaction.atomic
def processar_entrada(
    *,
    jid: str,
    texto: str,
    nome: str = "",
    wa_id: str = "",
    historico: bool = False,
    de_mim: bool = False,
    ts=None,
    tipo_midia: str = "",
    midia_b64: str = "",
    mime: str = "",
    nome_arquivo: str = "",
    telefone: str = "",
    jid_lid: str = "",
    nome_loja: str = "",
    reply_wa_id: str = "",
    reply_texto: str = "",
    reply_de_status: bool = False,
    reply_midia_b64: str = "",
    reply_mime: str = "",
    reply_tipo_midia: str = "",
    buraco: bool = False,
    buraco_desde=0,
) -> tuple[WhatsAppMensagemAgro | None, str]:
    jid_n = (jid or "").strip()
    bruto = f"{jid_n} {jid_lid or ''}".lower()
    if any(x in bruto for x in ("@broadcast", "@g.us", "@newsletter", "status@")):
        return None, "ignorado"
    lid = _jid_lid(jid_lid) or _jid_lid(jid_n)
    tel_limpo = _telefone_real(telefone) or _telefone_real(jid_n)
    if lid and not tel_limpo:
        pares = _mapa_lid_disco()
        tel_limpo = _telefone_real(str(pares.get(lid) or pares.get(jid_n) or ""))
    tel_extra = telefone_para_jid(tel_limpo) if tel_limpo else ""
    if tel_extra:
        jid_n = tel_extra
    if not jid_eh_chat_privado(jid_n) and not lid:
        return None, "ignorado"
    if lid and not jid_eh_chat_privado(jid_n):
        jid_n = lid
    t = str(texto or "").strip()
    tipo_n = (tipo_midia or "").strip().lower()[:16]
    if not t:
        t = {
            "image": "[imagem]",
            "audio": "[áudio]",
            "sticker": "[figurinha]",
            "video": "[vídeo]",
            "document": "[arquivo]",
        }.get(tipo_n, "[mensagem sem texto]")
    t = t[:TEXTO_MAX]
    wa = (wa_id or "").strip()[:80]
    if wa:
        antiga = WhatsAppMensagemAgro.objects.filter(wa_id=wa).first()
        if antiga is not None:
            if (
                tipo_n == "document"
                and (midia_b64 or "").strip()
                and not getattr(antiga.arquivo, "name", "")
            ):
                err_arq = anexar_midia(
                    antiga,
                    tipo_midia="document",
                    midia_b64=midia_b64,
                    mime=mime,
                    nome_arquivo=nome_arquivo,
                )
                if not err_arq and getattr(antiga.arquivo, "name", ""):
                    antiga.save(update_fields=["arquivo", "tipo_midia"])
                    _bump_msg_rev(antiga.conversa)
                    return antiga, ""
            return None, "duplicada"

    quando = _ts_aware(ts)
    idade_seg = (timezone.now() - quando).total_seconds() if ts not in (None, "", 0, "0") else 0
    if buraco:
        historico = True
    # Rede/reconnect do Zap manda msgs antigas como “ao vivo” → bot disparava sozinho.
    if not historico and idade_seg > BOT_AO_VIVO_SEG:
        historico = True
    if historico:
        limite = timezone.now() - timedelta(days=DIAS_HISTORICO)
        if quando < limite:
            return None, "ignorado"

    # Histórico antigo / eco: não cria chat novo (evita lista voltar após Limpar).
    # Mensagem recente de cliente: cria mesmo se veio marcada como histórico.
    # O celular da loja manda o pushName da empresa. Tira isso antes de achar o chat,
    # senão o nome do cliente vira o da loja.
    if de_mim and ((nome_loja or nome or "").strip()):
        lembrar_nome_zap_loja((nome_loja or nome or "").strip())
        nome = ""
    elif _nome_e_da_loja(nome, None):
        nome = ""
    if de_mim:
        conv = _achar_conversa(jid_n=jid_n, telefone=tel_limpo, nome=nome, jid_lid=lid)
        if conv is None and not historico:
            conv = _achar_ou_criar_conversa(jid_n=jid_n, telefone=tel_limpo, nome=nome, jid_lid=lid)
        if conv is None:
            return None, "ignorado"
    elif historico and idade_seg > BOT_AO_VIVO_SEG and not buraco:
        conv = _achar_conversa(jid_n=jid_n, telefone=tel_limpo, nome=nome, jid_lid=lid)
        if conv is None:
            return None, "ignorado"
    else:
        conv = _achar_ou_criar_conversa(jid_n=jid_n, telefone=tel_limpo, nome=nome, jid_lid=lid)
        if not buraco:
            historico = False
    if not conv.telefone and tel_limpo:
        conv.telefone = tel_limpo[:32]
    from produtos.atendimento_whatsapp_bot_config import (
        aviso_fora_da_conversa,
        carregar_bot,
        cfg_da_loja,
        cfg_flag,
        fora_do_horario,
    )

    cfg = carregar_bot()

    def _cfg_loja(loja_id: str | None = None) -> dict:
        loja = conv.loja if loja_id is None else loja_id
        if (
            str(loja or "") == WhatsAppConversaAgro.LOJA_PENDENTE
            and not cfg_flag(cfg, "separar_lojas")
        ):
            loja = WhatsAppConversaAgro.LOJA_CENTRO
        return cfg_da_loja(cfg, loja)

    aplicar_nome_cadastro(conv, perfil=nome, cfg=cfg)

    if de_mim and not historico and tipo_n in ("image", "audio", "sticker"):
        # Eco da foto que a tela acabou de mandar. Outra foto do celular não é eco.
        pend = (
            WhatsAppMensagemAgro.objects.filter(
                conversa=conv,
                direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
                tipo_midia=tipo_n,
                pendente_envio=True,
                criado_em__gte=timezone.now() - timedelta(seconds=45),
            )
            .order_by("id")
            .first()
        )
        if pend is not None:
            if pend.pendente_envio:
                marcar_enviadas([pend.pk], wa_id=wa or "", ack=2)
            elif wa and not (pend.wa_id or "").strip():
                pend.wa_id = wa
                pend.save(update_fields=["wa_id"])
            return None, "duplicada"
    elif de_mim and not historico:
        corte = timezone.now() - timedelta(seconds=45)
        eco = WhatsAppMensagemAgro.objects.filter(
            conversa=conv,
            direcao__in=[WhatsAppMensagemAgro.DIRECAO_OUT, WhatsAppMensagemAgro.DIRECAO_BOT],
            criado_em__gte=corte,
            texto=t,
        )
        if eco.exists():
            return None, "duplicada"
        for row in (
            WhatsAppMensagemAgro.objects.filter(
                conversa=conv,
                direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
                criado_em__gte=corte,
            )
            .exclude(autor_nome__iexact="Celular")
            .only("texto", "autor_nome")[:12]
        ):
            rt = str(row.texto or "")
            if rt == t or rt.replace("\u200b", "") == t.replace("\u200b", ""):
                return None, "duplicada"
        if wa:
            eco_wa = WhatsAppMensagemAgro.objects.filter(conversa=conv, wa_id=wa).first()
            if eco_wa is not None:
                return None, "duplicada"

    # Corrida notify×append / duas pontes: mesma msg com wa_id diferente é raro;
    # mesma conversa+texto+direção em ~4s = eco. Foto e áudio repetem o texto curto.
    # Conversa resolvida: texto igual do cliente é mensagem nova e reabre.
    if (
        not historico
        and t
        and tipo_n not in ("image", "audio", "sticker")
        and not (conv.arquivada and not de_mim)
    ):
        corte_eco = timezone.now() - timedelta(seconds=4)
        eco_vivo = WhatsAppMensagemAgro.objects.filter(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT if de_mim else WhatsAppMensagemAgro.DIRECAO_IN,
            texto=t,
            criado_em__gte=corte_eco,
            apagada=False,
        )
        if tipo_n:
            eco_vivo = eco_vivo.filter(tipo_midia=tipo_n)
        if eco_vivo.exists():
            return None, "duplicada"

    reply_wa_id, reply_texto, reply_de_status = completar_texto_citacao(
        conv, reply_wa_id, reply_texto, bool(reply_de_status)
    )

    direcao = WhatsAppMensagemAgro.DIRECAO_OUT if de_mim else WhatsAppMensagemAgro.DIRECAO_IN
    msg = WhatsAppMensagemAgro(
        conversa=conv,
        direcao=direcao,
        texto=t,
        wa_id=wa,
        pendente_envio=False,
        autor_nome="Celular" if de_mim else "",
        criado_em=quando,
        tipo_midia=tipo_n,
        reply_wa_id=(reply_wa_id or "")[:80],
        reply_texto=(reply_texto or "")[:200],
        ack=2 if de_mim else 0,
    )
    anexar_midia(msg, tipo_midia=tipo_n, midia_b64=midia_b64, mime=mime, nome_arquivo=nome_arquivo)
    try:
        msg.save()
    except IntegrityError:
        return None, "duplicada"
    try:
        _guardar_previa_status_citado(
            reply_wa_id=reply_wa_id,
            reply_de_status=bool(reply_de_status),
            reply_midia_b64=reply_midia_b64,
            reply_mime=reply_mime,
            reply_tipo_midia=reply_tipo_midia,
            jid=jid_n,
        )
    except Exception:
        pass
    if getattr(msg.arquivo, "name", ""):
        from produtos.atendimento_whatsapp_audio_texto import agendar_transcricao, deve_transcrever
        from produtos.atendimento_whatsapp_recursos import recurso_on

        if deve_transcrever(
            ligado=recurso_on(cfg, "feat_audio_texto"),
            historico=historico,
            tipo=tipo_n,
            tem_arquivo=True,
        ):
            agendar_transcricao(msg.pk)
    conv.ultima_preview = _preview(t)
    if buraco:
        era_ultima = not conv.ultima_em or quando >= conv.ultima_em
        if era_ultima:
            conv.ultima_em = quando
        if de_mim:
            loja_mais_nova = not WhatsAppMensagemAgro.objects.filter(
                conversa=conv,
                direcao__in=(
                    WhatsAppMensagemAgro.DIRECAO_OUT,
                    WhatsAppMensagemAgro.DIRECAO_BOT,
                ),
                apagada=False,
                criado_em__gt=quando,
            ).exists()
            if loja_mais_nova:
                desde = _ts_aware(buraco_desde) if buraco_desde else quando
                novo = WhatsAppMensagemAgro.objects.filter(
                    conversa=conv,
                    direcao=WhatsAppMensagemAgro.DIRECAO_IN,
                    apagada=False,
                    criado_em__gt=quando,
                    criado_em__gte=desde,
                ).count()
                atual = int(conv.nao_lidas or 0)
                if novo < atual:
                    conv.nao_lidas = novo
                if novo == 0:
                    conv.aguardando_loja = False
                    _marcar_ultima_saida(conv, direcao=direcao, ack=2, zerar_nao_lidas=True)
                elif novo < atual:
                    # O eco é uma saída anterior às mensagens pendentes.
                    # A espera começa com o cliente, nunca com esse envio.
                    conv.aguardando_loja = True
                    conv.extras = dict(conv.extras or {})
                    conv.extras.pop("fila_desde", None)
        else:
            loja_depois = WhatsAppMensagemAgro.objects.filter(
                conversa=conv,
                direcao__in=(
                    WhatsAppMensagemAgro.DIRECAO_OUT,
                    WhatsAppMensagemAgro.DIRECAO_BOT,
                ),
                apagada=False,
                criado_em__gt=quando,
            ).exists()
            if not loja_depois:
                conv.nao_lidas = int(conv.nao_lidas or 0) + 1
                iniciar_espera(conv, quando, mensagem_id=msg.pk)
                _marcar_ultima_saida(conv, direcao=direcao, ack=0, zerar_nao_lidas=False)
    if not historico:
        conv.ultima_em = timezone.now()
        if not de_mim:
            conv.nao_lidas = int(conv.nao_lidas or 0) + 1
            iniciar_espera(conv, quando, mensagem_id=msg.pk)
            # Cliente mandou msg → para de “digitando…”
            extras_t = dict(conv.extras) if isinstance(conv.extras, dict) else {}
            if extras_t.pop("typing_ate", None) is not None:
                conv.extras = extras_t
        else:
            conv.aguardando_loja = False
            _marcar_ultima_saida(conv, direcao=direcao, ack=2, zerar_nao_lidas=True)
        if not de_mim:
            _marcar_ultima_saida(conv, direcao=direcao, ack=0, zerar_nao_lidas=False)
    elif not conv.ultima_em:
        conv.ultima_em = quando

    campos_base = [
        "nome",
        "telefone",
        "ultima_preview",
        "ultima_em",
        "nao_lidas",
        "jid_lid",
        "aviso_fora_em",
        "aguardando_loja",
        "extras",
    ]
    # Qualquer msg ao vivo (cliente OU loja no celular/Web) tira de Resolvidas.
    if not historico or buraco:
        campos_base.extend(_desarquivar_por_atividade(conv))
    agora_local = timezone.localtime()
    loja_aviso = _loja_para_aviso(conv, t, cfg)
    if conv.aviso_fora_em and _pode_limpar_aviso_fora(cfg, loja_aviso, agora_local):
        conv.aviso_fora_em = None
    fone = _telefone_real(conv.telefone) or tel_limpo or _telefone_real(conv.jid)
    eh_fiado = interpretar_consulta_fiado(t, cfg)
    eh_pix = interpretar_pedido_pix(t, cfg)

    def _ok_loja(escolha: str) -> str:
        if escolha == str(cfg.get("loja2_id") or "vila"):
            return str(cfg.get("msg_ok_loja2") or MSG_OK_VILA)
        return str(cfg.get("msg_ok_loja1") or MSG_OK_CENTRO)

    def _marcar_saudacao_hoje() -> None:
        extras = dict(conv.extras) if isinstance(conv.extras, dict) else {}
        extras["saudacao_dia"] = timezone.localdate().isoformat()
        conv.extras = extras
        if "extras" not in campos_base:
            campos_base.append("extras")

    def _deve_enviar_saudacao() -> bool:
        if not cfg_flag(cfg, "enviar_boas_vindas"):
            return False
        if cfg_flag(cfg, "saudacao_so_em_horario") and fora_do_horario(_cfg_loja()):
            return False
        extras = conv.extras if isinstance(conv.extras, dict) else {}
        hoje = timezone.localdate().isoformat()
        if cfg_flag(cfg, "saudacao_nao_repetir_hoje") and str(extras.get("saudacao_dia") or "") == hoje:
            return False
        if cfg_flag(cfg, "saudacao_so_primeira_do_dia"):
            ini = timezone.make_aware(datetime.combine(timezone.localdate(), time.min))
            outras = (
                WhatsAppMensagemAgro.objects.filter(
                    conversa=conv,
                    direcao=WhatsAppMensagemAgro.DIRECAO_IN,
                    criado_em__gte=ini,
                )
                .exclude(pk=msg.pk)
                .exists()
            )
            if outras:
                return False
        return True

    def _texto_saudacao() -> str:
        return str(cfg.get("msg_boas_vindas") or "").strip()

    def _texto_menu_loja() -> str:
        menu = str(cfg.get("msg_menu") or MSG_MENU)
        from produtos.atendimento_whatsapp_recursos import recurso_on

        if recurso_on(cfg, "feat_menu_curto"):
            menu += str(cfg.get("msg_menu_curto_extra") or "")
        return menu

    def _ja_saudou_hoje() -> bool:
        extras = conv.extras if isinstance(conv.extras, dict) else {}
        return str(extras.get("saudacao_dia") or "") == timezone.localdate().isoformat()

    def _saudacao_sozinha() -> list[str]:
        if not _deve_enviar_saudacao() or _ja_saudou_hoje():
            return []
        out = textos_saudacao_ou_menu(
            tem_loja=True,
            saudacao=_texto_saudacao(),
            menu=_texto_menu_loja(),
        )
        if out:
            _marcar_saudacao_hoje()
        return out

    def _menu_textos() -> list[str]:
        tem = (getattr(conv, "loja", "") or "") in (
            WhatsAppConversaAgro.LOJA_CENTRO,
            WhatsAppConversaAgro.LOJA_VILA,
        )
        if tem:
            return _saudacao_sozinha()
        return textos_saudacao_ou_menu(tem_loja=False, saudacao="", menu=_texto_menu_loja())

    def _atraso_saudacao_cfg() -> dict:
        c = dict(cfg)
        try:
            sa = max(0, min(120, int(c.get("saudacao_atraso_seg") or 0)))
        except (TypeError, ValueError):
            sa = 0
        if sa > 0:
            c["atraso_resposta_seg"] = sa
        return c

    def _enviar_abertura(lote_msgs: list[str]) -> None:
        _enviar_lote_bot(conv, lote_msgs, _atraso_saudacao_cfg())

    # Pedido de chave Pix (Fiado + Pix ligado + chave no Bot). No máximo 1 vez por hora.
    if not historico and not de_mim and cfg_flag(cfg, "bot_ligado") and eh_pix:
        conv.save(update_fields=campos_base)
        if not pix_bloqueado_na_hora(conv.extras) and montar_lote_pix(cfg):
            enfileirar_pix_com_botao(conv, cfg)
            extras = dict(conv.extras) if isinstance(conv.extras, dict) else {}
            extras["pix_enviado_em"] = timezone.now().isoformat()
            conv.extras = extras
            conv.save(update_fields=["extras"])
        return msg, ""

    # Atalhos F / H / A (só se recurso ligado)
    if not historico and not de_mim and cfg_flag(cfg, "bot_ligado"):
        from produtos.atendimento_whatsapp_recursos import recurso_on

        if recurso_on(cfg, "feat_menu_curto"):
            cmd = _sem_acento(t).strip().lower()
            if cmd in ("h", "horario", "horário", "endereco", "endereço"):
                from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT as _BD

                cfg_h = _cfg_loja()
                if recurso_on(cfg, "feat_horario_bot"):
                    from produtos.atendimento_whatsapp_recursos import texto_horario_claro

                    txt_h = texto_horario_claro(cfg_h)
                else:
                    tpl = str(cfg_h.get("msg_horario_loja") or _BD.get("msg_horario_loja") or "")
                    txt_h = (
                        tpl.replace("{empresa}", str(cfg.get("nome_empresa") or ""))
                        .replace("{ini}", str(cfg_h.get("horario_ini") or "08:00"))
                        .replace("{fim}", str(cfg_h.get("horario_fim") or "18:00"))
                    )
                conv.save(update_fields=campos_base)
                if txt_h:
                    _enviar_lote_bot(conv, [txt_h], cfg)
                return msg, ""
            if cmd in ("a", "atendente", "humano", "pessoa"):
                conv.aguardando_loja = True
                campos_a = list(campos_base)
                if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE:
                    conv.loja = WhatsAppConversaAgro.LOJA_CENTRO
                    campos_a.append("loja")
                conv.save(update_fields=campos_a)
                _enviar_lote_bot(
                    conv,
                    ["Certo! Alguém da loja vai falar com você por aqui."],
                    cfg,
                )
                return msg, ""
            if cmd in ("f",) and cfg_flag(cfg, "fiado_ligado"):
                conv.save(update_fields=campos_base)
                _enviar_lote_bot(conv, [montar_texto_fiado(fone, cfg)], cfg)
                return msg, ""

    if de_mim and not historico and _centro_se_resposta_fora(conv):
        if "loja" not in campos_base:
            campos_base.append("loja")

    if historico or de_mim or not cfg_flag(cfg, "bot_ligado"):
        conv.save(update_fields=campos_base)
        return msg, ""

    lote: list[str] = []
    cfg_hora = _cfg_loja(loja_aviso or None)
    aviso = aviso_fora_da_conversa(cfg, loja_aviso, agora_local)
    if aviso:
        if eh_fiado and cfg_flag(cfg, "fiado_ligado"):
            conv.save(update_fields=campos_base)
            _enviar_lote_bot(conv, [montar_texto_fiado(fone, cfg)], cfg)
            return msg, ""
        if _pode_aviso_fora(conv, cfg_hora, texto=t, tipo_midia=tipo_n):
            lote.append(aviso)
            conv.aviso_fora_em = timezone.now()
        if not cfg_flag(cfg_hora, "ainda_atende_fora"):
            if (
                loja_aviso in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA)
                and conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE
            ):
                conv.loja = loja_aviso
                if "loja" not in campos_base:
                    campos_base.append("loja")
            conv.save(update_fields=campos_base)
            _enviar_lote_bot(conv, lote, cfg)
            return msg, ""

    if not cfg_flag(cfg, "separar_lojas"):
        campos = list(campos_base)
        if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE:
            conv.loja = WhatsAppConversaAgro.LOJA_CENTRO
            campos.append("loja")
        if eh_fiado and cfg_flag(cfg, "fiado_ligado"):
            conv.save(update_fields=campos)
            _enviar_lote_bot(conv, [montar_texto_fiado(fone, cfg)], cfg)
            return msg, ""
        if not conv.menu_enviado and _deve_enviar_saudacao():
            bv = _texto_saudacao()
            if bv:
                lote.append(bv)
                _marcar_saudacao_hoje()
            conv.menu_enviado = True
            campos.append("menu_enviado")
            if "extras" in campos_base and "extras" not in campos:
                campos.append("extras")
        conv.save(update_fields=campos)
        if lote:
            _enviar_abertura(lote)
        return msg, ""

    escolha = interpretar_loja(t, cfg) if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE else ""
    ordem_loja_primeiro = str(cfg.get("ordem") or "") == "loja_primeiro"

    def _fiado_fluxo() -> None:
        lote.append(montar_texto_fiado(fone, cfg))
        if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE and cfg_flag(cfg, "fiado_manda_menu"):
            if not conv.menu_enviado:
                conv.menu_enviado = True
                lote.extend(_menu_textos())

    if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE:
        if ordem_loja_primeiro and escolha:
            conv.loja = escolha
            conv.save(update_fields=campos_base + ["loja"])
            cfg_esc = _cfg_loja(escolha)
            _acrescentar_confirma_loja(
                lote,
                fechada=bool(aviso),
                ok=_ok_loja(escolha),
                ausencia=str(cfg_esc.get("msg_ausencia") or ""),
                ausencia_ligada=cfg_flag(cfg_esc, "ausencia_ligada"),
            )
            _enviar_lote_bot(conv, lote, cfg)
            return msg, ""
        if eh_fiado:
            _fiado_fluxo()
            campos = list(campos_base)
            if conv.menu_enviado:
                campos.append("menu_enviado")
            if "extras" in campos_base and "extras" not in campos:
                campos.append("extras")
            conv.save(update_fields=campos)
            _enviar_lote_bot(conv, lote, cfg)
            return msg, ""
        if escolha:
            conv.loja = escolha
            conv.save(update_fields=campos_base + ["loja"])
            cfg_esc = _cfg_loja(escolha)
            _acrescentar_confirma_loja(
                lote,
                fechada=bool(aviso),
                ok=_ok_loja(escolha),
                ausencia=str(cfg_esc.get("msg_ausencia") or ""),
                ausencia_ligada=cfg_flag(cfg_esc, "ausencia_ligada"),
            )
            _enviar_lote_bot(conv, lote, cfg)
            return msg, ""
        if not conv.menu_enviado:
            conv.menu_enviado = True
            campos_m = list(campos_base) + ["menu_enviado"]
            lote.extend(_menu_textos())
            if "extras" in campos_base and "extras" not in campos_m:
                campos_m.append("extras")
            conv.save(update_fields=campos_m)
            _enviar_abertura(lote)
            return msg, ""
        conv.save(update_fields=campos_base)
        if cfg_flag(cfg, "repetir_menu"):
            lote.append(str(cfg.get("msg_pedir_de_novo") or MSG_PEDIR_DE_NOVO))
        _enviar_lote_bot(conv, lote, cfg)
        return msg, ""

    if eh_fiado and cfg_flag(cfg, "fiado_ligado"):
        conv.save(update_fields=campos_base)
        lote.append(montar_texto_fiado(fone, cfg))
        _enviar_lote_bot(conv, lote, cfg)
        return msg, ""

    if not lote and conv.loja in (
        WhatsAppConversaAgro.LOJA_CENTRO,
        WhatsAppConversaAgro.LOJA_VILA,
    ):
        lote.extend(_saudacao_sozinha())

    conv.save(update_fields=campos_base)
    if lote:
        _enviar_lote_bot(conv, lote, cfg)
    return msg, ""


def enviar_loja(
    *,
    conversa_id: int,
    texto: str,
    autor: str = "",
    tipo_midia: str = "",
    midia_b64: str = "",
    mime: str = "",
    nome_arquivo: str = "",
    reply_to_id: int = 0,
    figurinha_id: int = 0,
    loja_painel: str = "",
) -> tuple[WhatsAppMensagemAgro | None, str]:
    t = str(texto or "").strip()
    tipo_n = (tipo_midia or "").strip().lower()[:16]
    raw = None
    try:
        fid = int(figurinha_id or 0)
    except (TypeError, ValueError):
        fid = 0
    if fid > 0:
        fig = WhatsAppFigurinhaAgro.objects.filter(pk=fid).first()
        if not fig or not getattr(fig.arquivo, "name", ""):
            return None, "Figurinha não encontrada."
        try:
            fh = fig.arquivo.open("rb")
            try:
                raw = fh.read()
            finally:
                fh.close()
        except Exception:
            return None, "Figurinha não encontrada."
        if not raw:
            return None, "Figurinha não encontrada."
        tipo_n = "sticker"
        if not t:
            t = "[figurinha]"
    if tipo_n and tipo_n not in ("image", "audio", "sticker"):
        return None, "Só foto, áudio ou figurinha."
    teto_midia = MAX_IMAGEM_ZAPI_BYTES if tipo_n == "image" else MAX_SAIDA_MIDIA_BYTES
    if (midia_b64 or tipo_n) and raw is None:
        raw, err = _b64_para_bytes(midia_b64, teto=teto_midia)
        if err:
            return None, err
        if tipo_n and raw is None:
            return None, "Arquivo da foto/áudio não chegou."
    if not t and raw is None:
        return None, "Digite uma mensagem ou envie foto/áudio."
    if not t and raw is not None:
        if tipo_n == "sticker":
            t = "[figurinha]"
        else:
            t = "[imagem]" if tipo_n == "image" else "[áudio]"
    if len(t) > TEXTO_MAX:
        return None, f"Máximo {TEXTO_MAX} caracteres."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE:
        loja_resp = (loja_painel or "").strip().lower()
        if loja_resp in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
            conv.loja = loja_resp
            conv.save(update_fields=["loja"])
        elif conv.origem_abertura != "loja":
            from produtos.atendimento_whatsapp_bot_config import carregar_bot, cfg_flag

            if cfg_flag(carregar_bot(), "separar_lojas"):
                return None, "Cliente ainda não escolheu a loja."
            conv.loja = WhatsAppConversaAgro.LOJA_CENTRO
            conv.save(update_fields=["loja"])
    reply_wa = ""
    reply_txt = ""
    try:
        rid = int(reply_to_id or 0)
    except (TypeError, ValueError):
        rid = 0
    if rid > 0:
        alvo = WhatsAppMensagemAgro.objects.filter(pk=rid, conversa_id=conv.pk).first()
        if alvo and (alvo.wa_id or "").strip():
            reply_wa = (alvo.wa_id or "").strip()[:80]
            reply_txt = (alvo.texto or "")[:200]
    m = _enfileirar_saida(
        conv,
        t,
        direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
        autor=autor,
        tipo_midia=tipo_n,
        midia_raw=raw,
        mime=mime,
        nome_arquivo=nome_arquivo,
        teto_midia=teto_midia,
        reply_wa_id=reply_wa,
        reply_texto=reply_txt,
    )
    # Loja mandou do Zap em conversa Resolvida → volta pra Ativas + desarquiva no oficial.
    if m is not None and getattr(conv, "arquivada", False):
        reabrir_conversa(int(conv.pk), sync_zap=True)
    if m is not None:
        try:
            agendar_foto_do_contato(conv)
        except Exception:
            pass
    return m, ""


def _novos_loja_24h() -> int:
    corte = timezone.now() - timedelta(hours=24)
    return WhatsAppConversaAgro.objects.filter(
        origem_abertura="loja", criado_em__gte=corte
    ).count()


@transaction.atomic
def abrir_conversa_saida(
    *,
    telefone: str,
    loja: str,
    texto: str,
    nome: str = "",
    autor: str = "",
) -> tuple[WhatsAppMensagemAgro | None, str]:
    jid = telefone_para_jid(telefone)
    if not jid:
        return None, "Número inválido."
    loja_n = (loja or "").strip().lower()
    if loja_n not in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return None, "Escolha Centro ou Vila."
    t = str(texto or "").strip()
    if not t:
        return None, "Digite uma mensagem."
    if len(t) > TEXTO_MAX:
        return None, f"Máximo {TEXTO_MAX} caracteres."
    conv = WhatsAppConversaAgro.objects.select_for_update().filter(jid=jid[:80]).first()
    if conv is None:
        if _novos_loja_24h() >= MAX_NOVOS_DIA:
            return None, "Limite de conversas novas hoje (20). Sem disparo em massa."
        conv = WhatsAppConversaAgro.objects.create(
            jid=jid[:80],
            telefone=jid_para_telefone(jid),
            nome=(nome or "")[:120],
            loja=loja_n,
            menu_enviado=True,
            origem_abertura="loja",
        )
        aplicar_nome_cadastro(conv)
        conv.save(update_fields=["nome"])
    else:
        campos = []
        if conv.loja == WhatsAppConversaAgro.LOJA_PENDENTE:
            conv.loja = loja_n
            campos.append("loja")
        if nome and not _nome_e_da_loja(nome, None) and not conv.nome:
            conv.nome = nome[:120]
        aplicar_nome_cadastro(conv)
        campos.append("nome")
        conv.save(update_fields=campos)
    return enviar_loja(conversa_id=int(conv.pk), texto=t, autor=autor)


@transaction.atomic
def abrir_conversa_busca(*, telefone: str, nome: str = "", jid: str = "") -> tuple[WhatsAppConversaAgro | None, str]:
    raw_jid = (jid or "").strip()
    lid = _jid_lid(raw_jid) or _jid_lid(telefone)
    phone_jid = telefone_para_jid(telefone)
    if not phone_jid and raw_jid.endswith("@s.whatsapp.net"):
        phone_jid = raw_jid[:80]
    if lid and not phone_jid:
        phone_jid = _phone_jid_de_lid(lid)
    if not phone_jid and lid:
        conv = (
            WhatsAppConversaAgro.objects.select_for_update()
            .filter(Q(jid_lid=lid) | Q(jid=lid[:80]))
            .first()
        )
        if conv is None:
            if _novos_loja_24h() >= MAX_NOVOS_DIA:
                return None, "Limite de conversas novas hoje (20)."
            conv = WhatsAppConversaAgro.objects.create(
                jid=lid[:80],
                jid_lid=lid[:80],
                telefone="",
                nome=(nome or "")[:120],
                loja=WhatsAppConversaAgro.LOJA_PENDENTE,
                menu_enviado=True,
                origem_abertura="loja",
            )
        if nome and not _nome_e_da_loja(nome, None) and not conv.nome:
            conv.nome = nome[:120]
        aplicar_nome_cadastro(conv)
        aplicar_nome_agenda(conv)
        conv.save(update_fields=["nome", "telefone", "jid_lid"])
        return conv, ""
    jid_n = phone_jid
    if not jid_n:
        return None, "Número inválido."
    conv = _achar_ou_criar_conversa(jid_n=jid_n, telefone=telefone or jid_para_telefone(jid_n), nome=nome, jid_lid=lid)
    if nome and not _nome_e_da_loja(nome, None) and (not conv.nome or _nome_parece_telefone(conv.nome, conv.telefone)):
        conv.nome = nome[:120]
    if not conv.telefone:
        conv.telefone = jid_para_telefone(jid_n)
    # Busca/Chamar = abertura pela loja (não misturar com fila «cliente ainda não escolheu»).
    if conv.origem_abertura != "loja":
        conv.origem_abertura = "loja"
    if not conv.menu_enviado:
        conv.menu_enviado = True
    aplicar_nome_cadastro(conv)
    aplicar_nome_agenda(conv)
    conv.save(update_fields=["nome", "telefone", "origem_abertura", "menu_enviado"])
    return conv, ""


def buscar_contatos_envio(termo: str, *, limit: int = 20) -> list[dict]:
    lim = max(1, min(int(limit or 20), 40))
    t = (termo or "").strip()
    if len(t) < 1:
        return []
    dig = re.sub(r"\D+", "", t)
    out: list[dict] = []
    seen: set[str] = set()

    def _add(origem: str, nome: str, telefone: str, jid: str) -> None:
        if len(out) >= lim:
            return
        j = (jid or telefone_para_jid(telefone) or "").strip()[:80]
        if not j or j in seen:
            return
        seen.add(j)
        conv = WhatsAppConversaAgro.objects.filter(Q(jid=j) | Q(jid_lid=j)).first()
        if conv is None:
            tel_hit = _telefone_real(telefone) or _telefone_real(j)
            if tel_hit:
                conv = WhatsAppConversaAgro.objects.filter(
                    Q(telefone=tel_hit)
                    | Q(telefone=tel_hit[-11:] if len(tel_hit) >= 11 else tel_hit)
                    | Q(jid=telefone_para_jid(tel_hit))
                ).first()
        foto = _foto_url_local(conv) if conv is not None else ""
        out.append(
            {
                "origem": origem,
                "nome": (nome or "")[:120],
                "telefone": (telefone or jid_para_telefone(j))[:32],
                "jid": j,
                "jid_lid": ((conv.jid_lid or "")[:80] if conv is not None else ""),
                "conversa_id": int(conv.pk) if conv else 0,
                "loja": (conv.loja if conv else "") or "",
                "foto_url": foto,
            }
        )

    if len(t) >= 2:
        pedir_agenda_zap(t)

    cli = ClienteAgro.objects.filter(ativo=True).exclude(whatsapp="")
    q = Q(nome__icontains=t)
    if dig:
        q |= Q(whatsapp__icontains=dig)
    for c in cli.filter(q).order_by("nome")[:lim]:
        _add("cadastro", c.nome or "", c.whatsapp or "", telefone_para_jid(c.whatsapp or ""))

    convs = WhatsAppConversaAgro.objects.filter(Q(nome__icontains=t) | Q(telefone__icontains=dig or t))
    for c in convs.order_by("-ultima_em")[:lim]:
        _add("conversa", c.nome or "", c.telefone or "", c.jid)

    ag = WhatsAppAgendaContatoAgro.objects.exclude(nome="").order_by("nome")
    tn = _sem_acento(t.lower())
    for c in ag[:2500]:
        if len(out) >= lim:
            break
        cn = _sem_acento((c.nome or "").lower())
        if (tn and tn in cn) or (dig and dig in re.sub(r"\D+", "", c.telefone or "")):
            _add("zap", c.nome or "", c.telefone or "", c.jid)

    if dig and len(dig) >= 10:
        _add("número", "", dig, telefone_para_jid(dig))
    return out


def _phone_jid_de_lid(lid: str) -> str:
    lid_n = _jid_lid(lid)
    if not lid_n:
        return ""
    conv = (
        WhatsAppConversaAgro.objects.filter(jid_lid=lid_n)
        .exclude(jid__endswith="@lid")
        .only("jid")
        .first()
    )
    if conv and (conv.jid or "").endswith("@s.whatsapp.net"):
        return conv.jid
    data = _mapa_lid_disco()
    if isinstance(data, dict):
        for k, v in data.items():
            if _jid_lid(str(k)) == lid_n:
                j = telefone_para_jid(str(v))
                if j:
                    return j
    return ""


def _vcard_desdobrar(texto: str) -> str:
    t = re.sub(r"=\r?\n", "", texto or "")
    linhas: list[str] = []
    for ln in t.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if linhas and (ln.startswith(" ") or ln.startswith("\t")):
            linhas[-1] += ln[1:]
        else:
            linhas.append(ln)
    return "\n".join(linhas)


def _vcard_decode_valor(valor: str, meta: str) -> str:
    v = (valor or "").strip()
    m = (meta or "").upper()
    if "QUOTED-PRINTABLE" in m:
        try:
            import quopri

            v = quopri.decodestring(v.encode("utf-8", errors="replace")).decode("utf-8", errors="replace")
        except Exception:
            pass
    return re.sub(r"\s+", " ", v).strip()


def _vcard_tel_digits(raw: str) -> str:
    d = re.sub(r"\D+", "", raw or "")
    while d.startswith("0") and len(d) > 11:
        d = d[1:]
    if d.startswith("55") and len(d) >= 12:
        return d
    if len(d) in (10, 11):
        return "55" + d
    if 12 <= len(d) <= 15:
        return d
    return ""


def parse_agenda_vcard(texto: str) -> list[dict]:
    """Extrai nome + telefone de um .vcf (agenda do celular)."""
    bloco = _vcard_desdobrar(texto)
    itens: list[dict] = []
    seen: set[str] = set()
    cards = re.split(r"(?i)BEGIN:VCARD", bloco)
    for card in cards:
        if not card.strip():
            continue
        nome = ""
        tels: list[tuple[int, str]] = []
        for ln in card.split("\n"):
            if ":" not in ln:
                continue
            meta, val = ln.split(":", 1)
            key = meta.split(";", 1)[0].upper()
            mu = meta.upper()
            if key == "FN":
                nome = _vcard_decode_valor(val, meta) or nome
            elif key == "N" and not nome:
                parts = [_vcard_decode_valor(p, meta) for p in val.split(";")]
                nome = " ".join(p for p in parts if p).strip()
            elif key == "TEL":
                dig = _vcard_tel_digits(val)
                if not dig:
                    continue
                score = 0
                if "WHATSAPP" in mu:
                    score += 30
                if "PREF" in mu:
                    score += 10
                if "CELL" in mu or "MOBILE" in mu or "VOICE" in mu:
                    score += 5
                tels.append((score, dig))
        if not tels:
            continue
        tels.sort(key=lambda x: (-x[0], x[1]))
        dig = tels[0][1]
        jid = telefone_para_jid(dig)
        if not jid or jid in seen:
            continue
        seen.add(jid)
        itens.append({"jid": jid, "nome": (nome or "")[:120], "telefone": dig[:32]})
        if len(itens) >= 5000:
            break
    return itens


def importar_agenda_vcard(texto: str) -> dict:
    itens = parse_agenda_vcard(texto)
    n = 0
    for i in range(0, len(itens), 500):
        n += gravar_agenda_zap(itens[i : i + 500])
    return {"ok": True, "lidos": len(itens), "gravados": n}


def gravar_agenda_zap(itens: list, *, pedido_id: int = 0) -> int:
    n = 0
    if not isinstance(itens, list):
        itens = []
    for raw in itens[:2000]:
        if not isinstance(raw, dict):
            continue
        jid_raw = str(raw.get("jid") or "").strip()[:80]
        lid = _jid_lid(str(raw.get("jid_lid") or "")) or _jid_lid(jid_raw)
        tel = str(raw.get("telefone") or "")[:32]
        dig = re.sub(r"\D+", "", tel)
        phone = ""
        if dig and 10 <= len(dig) <= 13:
            phone = telefone_para_jid(tel)
        if jid_raw.endswith("@s.whatsapp.net"):
            phone = jid_raw
        if lid and not phone:
            phone = _phone_jid_de_lid(lid)
        key = (phone or lid or jid_raw)[:80]
        if not (key.endswith("@s.whatsapp.net") or key.endswith("@lid")):
            continue
        tel_ok = str(raw.get("telefone") or jid_para_telefone(key))[:32]
        if key.endswith("@lid"):
            tel_ok = str(raw.get("telefone") or "")[:32]
        nome = str(raw.get("nome") or "")[:120]
        if _nome_e_da_loja(nome, None):
            nome = ""
        prev = WhatsAppAgendaContatoAgro.objects.filter(jid=key).only("nome").first()
        if prev and prev.nome and not nome:
            nome = prev.nome
        WhatsAppAgendaContatoAgro.objects.update_or_create(
            jid=key, defaults={"telefone": tel_ok, "nome": nome}
        )
        if nome:
            q_conv = WhatsAppConversaAgro.objects.filter(Q(jid=key) | Q(jid_lid=key))
            if tel_ok:
                dig_ag = re.sub(r"\D+", "", tel_ok)
                if dig_ag:
                    q_conv = WhatsAppConversaAgro.objects.filter(
                        Q(jid=key)
                        | Q(jid_lid=key)
                        | Q(telefone=tel_ok)
                        | Q(telefone=dig_ag)
                        | Q(telefone=dig_ag[-11:] if len(dig_ag) >= 11 else dig_ag)
                    )
            for conv in q_conv:
                if _nome_e_da_loja(nome, None):
                    continue
                if not conv.nome or _nome_parece_telefone(conv.nome, conv.telefone) or _nome_e_da_loja(conv.nome, None):
                    conv.nome = nome[:120]
                    conv.save(update_fields=["nome"])
        n += 1
    if pedido_id:
        marcar_pedido(int(pedido_id), ok=True)
    return n


def listar_pedidos_pendentes(limit: int = 3) -> list[dict]:
    lim = max(1, min(int(limit or 3), 8))
    qs = list(
        WhatsAppPontePedidoAgro.objects.filter(
            status=WhatsAppPontePedidoAgro.STATUS_PENDENTE
        ).order_by("id")[:20]
    )
    qs.sort(
        key=lambda p: (
            0
            if p.tipo
            in (WhatsAppPontePedidoAgro.TIPO_APAGAR, WhatsAppPontePedidoAgro.TIPO_ARQUIVAR)
            else 1,
            p.pk,
        )
    )
    qs = qs[:lim]
    out = []
    for p in qs:
        payload = p.payload if isinstance(p.payload, dict) else {}
        item = {
            "id": int(p.pk),
            "tipo": p.tipo,
            "jid": p.jid or "",
        }
        item.update(payload)
        out.append(item)
    return out


def marcar_pedido(pedido_id: int, *, ok: bool, erro: str = "") -> None:
    try:
        p = WhatsAppPontePedidoAgro.objects.get(pk=int(pedido_id))
    except (WhatsAppPontePedidoAgro.DoesNotExist, TypeError, ValueError):
        return
    p.status = WhatsAppPontePedidoAgro.STATUS_OK if ok else WhatsAppPontePedidoAgro.STATUS_ERRO
    p.erro = (erro or "")[:200]
    p.save(update_fields=["status", "erro"])
    if ok and p.tipo == WhatsAppPontePedidoAgro.TIPO_APAGAR:
        payload = p.payload if isinstance(p.payload, dict) else {}
        try:
            mid = int(payload.get("mensagem_id") or 0)
        except (TypeError, ValueError):
            mid = 0
        if mid:
            _marcar_mensagem_apagada(mid)


def _marcar_mensagem_apagada(mensagem_id: int) -> None:
    try:
        m = WhatsAppMensagemAgro.objects.get(pk=int(mensagem_id))
    except (WhatsAppMensagemAgro.DoesNotExist, TypeError, ValueError):
        return
    if m.apagada:
        return
    campos = ["apagada", "pendente_envio", "texto", "tipo_midia"]
    m.apagada = True
    m.pendente_envio = False
    m.texto = "Mensagem apagada"
    m.tipo_midia = ""
    if m.arquivo:
        try:
            m.arquivo.delete(save=False)
        except Exception:
            pass
        m.arquivo = None
        campos.append("arquivo")
    m.save(update_fields=campos)


def _telefone_apagar_zapi(conv) -> str:
    numero = _telefone_zapi(getattr(conv, "telefone", "") or "")
    jid = str(getattr(conv, "jid", "") or "")
    if not numero and jid.endswith("@s.whatsapp.net"):
        numero = _telefone_zapi(jid.split("@")[0])
    if numero:
        return numero
    lid = str(getattr(conv, "jid_lid", "") or "").strip()
    if not lid and jid.endswith("@lid"):
        lid = jid
    if lid:
        return lid[:80]
    return "0"


def _zapi_apagar_mensagem(wa_id: str, phone: str) -> tuple[bool, str]:
    """Apaga para todos pela Z-API Omni (rota de compatibilidade da loja)."""
    _url, canal, secret, _numero, token = zapi_cfg()
    wa = (wa_id or "").strip()
    if not (canal and secret and token and wa):
        return False, "Z-API sem dados para apagar."
    consulta = urllib.parse.urlencode(
        {"messageId": wa, "phone": (phone or "0"), "owner": "true"}
    )
    dest = (
        "https://zapi.omni.z-api.io/channels/"
        + canal
        + "/token/"
        + token
        + "/messages?"
        + consulta
    )
    req = urllib.request.Request(
        dest,
        headers={
            "Authorization": "Bearer " + secret,
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0",
        },
        method="DELETE",
    )
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            code = int(getattr(resp, "status", 200) or 200)
    except urllib.error.HTTPError as exc:
        return False, "Z-API não apagou (" + str(int(exc.code or 0)) + ")."
    except Exception:
        return False, "Z-API não respondeu."
    if code != 200:
        return False, "Z-API não apagou."
    try:
        data = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        data = {}
    if isinstance(data, dict) and data.get("value") is False:
        return False, "Z-API não apagou."
    return True, ""


def pedir_apagar_mensagem(mensagem_id: int) -> tuple[bool, str]:
    """Apaga no Zap (pra todos) mensagem enviada pela loja/bot; some também no Agro."""
    import time

    try:
        m = WhatsAppMensagemAgro.objects.select_related("conversa").get(pk=int(mensagem_id))
    except (WhatsAppMensagemAgro.DoesNotExist, TypeError, ValueError):
        return False, "Mensagem não encontrada."
    if m.apagada:
        return True, ""
    if m.direcao not in (WhatsAppMensagemAgro.DIRECAO_OUT, WhatsAppMensagemAgro.DIRECAO_BOT):
        return False, "Só dá para apagar mensagem enviada pela loja."
    if m.pendente_envio and not (m.wa_id or "").strip():
        _marcar_mensagem_apagada(m.pk)
        return True, ""
    wa = (m.wa_id or "").strip()
    if not wa:
        return False, "Essa mensagem ainda não tem ID do Zap. Espere uns segundos e tente de novo."
    conv = m.conversa
    if zapi_modo_servico():
        ok_z, err_z = _zapi_apagar_mensagem(wa, _telefone_apagar_zapi(conv))
        if not ok_z:
            return False, err_z or "Z-API não apagou."
        _marcar_mensagem_apagada(m.pk)
        return True, ""
    envio = _jid_envio(conv)
    recente = WhatsAppPontePedidoAgro.objects.filter(
        tipo=WhatsAppPontePedidoAgro.TIPO_APAGAR,
        status=WhatsAppPontePedidoAgro.STATUS_PENDENTE,
        criado_em__gte=timezone.now() - timedelta(seconds=20),
    ).first()
    if recente:
        prev = recente.payload if isinstance(recente.payload, dict) else {}
        if int(prev.get("mensagem_id") or 0) == int(m.pk):
            p = recente
        else:
            p = None
    else:
        p = None
    if p is None:
        p = WhatsAppPontePedidoAgro.objects.create(
            tipo=WhatsAppPontePedidoAgro.TIPO_APAGAR,
            jid=envio,
            payload={
                "mensagem_id": int(m.pk),
                "wa_id": wa[:80],
                "from_me": True,
                "jid_phone": (conv.jid if (conv.jid or "").endswith("@s.whatsapp.net") else "")[:80],
                "jid_lid": (_jid_lid(getattr(conv, "jid_lid", "") or "") or "")[:80],
            },
        )
    for _ in range(28):
        time.sleep(0.45)
        p.refresh_from_db()
        if p.status == WhatsAppPontePedidoAgro.STATUS_OK:
            return True, ""
        if p.status == WhatsAppPontePedidoAgro.STATUS_ERRO:
            return False, (p.erro or "WhatsApp não apagou (prazo ou ponte).")[:180]
    return False, "Demorou — confira se a ponte (.bat) está ligada e tente de novo."


def pedir_agenda_zap(termo: str = "") -> tuple[WhatsAppPontePedidoAgro | None, str]:
    q = (termo or "").strip()[:80]
    recente = WhatsAppPontePedidoAgro.objects.filter(
        tipo=WhatsAppPontePedidoAgro.TIPO_CONTATOS,
        status=WhatsAppPontePedidoAgro.STATUS_PENDENTE,
        criado_em__gte=timezone.now() - timedelta(seconds=8),
    ).first()
    if recente:
        prev = recente.payload if isinstance(recente.payload, dict) else {}
        if str(prev.get("q") or "") == q:
            return recente, ""
    p = WhatsAppPontePedidoAgro.objects.create(
        tipo=WhatsAppPontePedidoAgro.TIPO_CONTATOS,
        payload={"q": q} if q else {},
    )
    return p, ""


def pedir_historico_conversa(conversa_id: int) -> tuple[WhatsAppPontePedidoAgro | None, str]:
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    envio = _jid_envio(conv)
    recente = WhatsAppPontePedidoAgro.objects.filter(
        tipo=WhatsAppPontePedidoAgro.TIPO_HISTORICO,
        jid=envio,
        criado_em__gte=timezone.now() - timedelta(seconds=90),
    ).exclude(status=WhatsAppPontePedidoAgro.STATUS_ERRO).first()
    if recente:
        return recente, ""
    oldest = (
        WhatsAppMensagemAgro.objects.filter(conversa=conv)
        .exclude(wa_id="")
        .order_by("criado_em", "id")
        .first()
    )
    if oldest is None:
        return None, "Ainda não tem mensagem deste chat depois do QR. Sem isso o Zap não libera o passado."
    ts_ms = int(oldest.criado_em.timestamp() * 1000) if oldest.criado_em else int(timezone.now().timestamp() * 1000)
    p = WhatsAppPontePedidoAgro.objects.create(
        tipo=WhatsAppPontePedidoAgro.TIPO_HISTORICO,
        jid=envio,
        payload={
            "count": MAX_HIST_MSGS,
            "oldest_id": oldest.wa_id,
            "oldest_from_me": oldest.direcao != WhatsAppMensagemAgro.DIRECAO_IN,
            "oldest_ts": ts_ms,
            "jid_phone": (conv.jid if (conv.jid or "").endswith("@s.whatsapp.net") else "")[:80],
        },
    )
    return p, ""


def pedir_codigo_pareamento(telefone: str) -> tuple[WhatsAppPontePedidoAgro | None, str]:
    d = re.sub(r"\D+", "", telefone or "")
    if len(d) in (10, 11):
        d = "55" + d
    if len(d) < 12 or len(d) > 13:
        return None, "Número da loja com DDD (ex.: 13 9xxxx-xxxx)."
    recente = WhatsAppPontePedidoAgro.objects.filter(
        tipo=WhatsAppPontePedidoAgro.TIPO_PAIRING,
        status=WhatsAppPontePedidoAgro.STATUS_PENDENTE,
        criado_em__gte=timezone.now() - timedelta(seconds=20),
    ).first()
    if recente:
        return recente, ""
    p = WhatsAppPontePedidoAgro.objects.create(
        tipo=WhatsAppPontePedidoAgro.TIPO_PAIRING,
        payload={"telefone": d},
    )
    return p, ""


def pedir_trocar_whatsapp() -> tuple[WhatsAppPontePedidoAgro | None, str]:
    """Desliga a sessão neste PC → novo QR / código."""
    recente = WhatsAppPontePedidoAgro.objects.filter(
        tipo=WhatsAppPontePedidoAgro.TIPO_LOGOUT,
        status=WhatsAppPontePedidoAgro.STATUS_PENDENTE,
        criado_em__gte=timezone.now() - timedelta(seconds=15),
    ).first()
    if recente:
        return recente, ""
    p = WhatsAppPontePedidoAgro.objects.create(tipo=WhatsAppPontePedidoAgro.TIPO_LOGOUT, payload={})
    return p, ""


def excluir_conversa(conversa_id: int) -> tuple[bool, str]:
    try:
        cid = int(conversa_id)
    except (TypeError, ValueError):
        return False, "Conversa inválida."
    n, _ = WhatsAppConversaAgro.objects.filter(pk=cid).delete()
    if not n:
        return False, "Conversa não encontrada."
    return True, ""


def excluir_todas_conversas() -> int:
    """Some a lista no Agro. Não mexe no Zap do celular."""
    n = WhatsAppConversaAgro.objects.count()
    WhatsAppConversaAgro.objects.all().delete()
    return int(n or 0)


def agir_conversas_lote(ids, acao: str, *, operador: str = "") -> tuple[int, str]:
    """Arquivar, reabrir, apagar ou zerar não-lidas — só os ids marcados (máx. 80)."""
    acao_n = (acao or "").strip().lower()
    if acao_n not in ("arquivar", "reabrir", "apagar", "lidas"):
        return 0, "Ação inválida."
    limpos: list[int] = []
    for raw in ids or []:
        try:
            n = int(raw)
        except (TypeError, ValueError):
            continue
        if n > 0 and n not in limpos:
            limpos.append(n)
        if len(limpos) >= 80:
            break
    if not limpos:
        return 0, "Nenhuma conversa marcada."
    feitos = 0
    for cid in limpos:
        if acao_n == "arquivar":
            ok, _err = arquivar_conversa(cid, operador=operador)
        elif acao_n == "reabrir":
            ok, _err = reabrir_conversa(cid)
        elif acao_n == "apagar":
            ok, _err = excluir_conversa(cid)
        else:
            marcar_lidas(cid)
            ok = True
        if ok:
            feitos += 1
    return feitos, ""


def definir_loja(conversa_id: int, loja: str) -> tuple[WhatsAppConversaAgro | None, str]:
    loja_n = (loja or "").strip().lower()
    if loja_n not in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return None, "Loja inválida."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    conv.loja = loja_n
    conv.save(update_fields=["loja"])
    return conv, ""


@transaction.atomic
def transferir_conversa(
    conversa_id: int, loja: str, *, autor: str = "", nota: str = ""
) -> tuple[WhatsAppConversaAgro | None, str]:
    dest = (loja or "").strip().lower()
    if dest not in (WhatsAppConversaAgro.LOJA_CENTRO, WhatsAppConversaAgro.LOJA_VILA):
        return None, "Escolha Centro ou Vila."
    try:
        conv = WhatsAppConversaAgro.objects.select_for_update().get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    if conv.loja == dest:
        return None, "Já está nessa loja."
    from produtos.atendimento_whatsapp_bot_config import carregar_bot, cfg_flag
    from produtos.atendimento_whatsapp_recursos import recurso_on, salvar_conversa_extras

    cfg = carregar_bot()
    nota_n = str(nota or "").strip()[:400]
    if recurso_on(cfg, "feat_xfer_nota") and nota_n:
        salvar_conversa_extras(
            conv,
            {
                "nota": nota_n,
                "nota_autor": (autor or "")[:80],
                "nota_em": timezone.now().isoformat(),
            },
        )
    conv.loja = dest
    conv.nao_lidas = int(conv.nao_lidas or 0) + 1
    campos = ["loja", "nao_lidas"]
    if not conv.arquivada:
        iniciar_espera(conv, timezone.now())
        campos.extend(["aguardando_loja", "extras"])
    conv.save(update_fields=campos)
    rotulo = "Centro" if dest == WhatsAppConversaAgro.LOJA_CENTRO else "Vila Elias"
    if cfg_flag(cfg, "xfer_avisar_cliente", default=True):
        txt = (
            f"Seu atendimento foi passado para a loja *{rotulo}*. "
            "Eles continuam falando com você por aqui."
        )
        _enfileirar_saida(
            conv,
            txt,
            direcao=WhatsAppMensagemAgro.DIRECAO_BOT,
            autor=(autor or "Loja")[:120],
        )
        # O aviso automático zera a leitura da saída. O repasse ainda é novo para o destino.
        if not conv.arquivada and not conv.nao_lidas:
            conv.nao_lidas = 1
            conv.save(update_fields=["nao_lidas"])
    return conv, ""


@transaction.atomic
def resetar_escolha_loja(conversa_id: int, *, autor: str = "") -> tuple[WhatsAppConversaAgro | None, str]:
    """Tira a loja e manda o menu de novo para o cliente escolher."""
    try:
        conv = WhatsAppConversaAgro.objects.select_for_update().get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None, "Conversa não encontrada."
    from produtos.atendimento_whatsapp_bot_config import carregar_bot

    cfg = carregar_bot()
    conv.loja = WhatsAppConversaAgro.LOJA_PENDENTE
    conv.menu_enviado = False
    iniciar_espera(conv, timezone.now())
    conv.save(update_fields=["loja", "menu_enviado", "aguardando_loja", "extras"])
    menu = str(cfg.get("msg_menu") or "").strip()
    if menu:
        _enviar_lote_bot(conv, [menu], cfg)
        conv.menu_enviado = True
        conv.save(update_fields=["menu_enviado"])
    return conv, ""


def toque_heartbeat() -> WhatsAppPonteEstadoAgro | None:
    """Marca ponte viva. No máximo 1 gravação a cada ~25s (poll curto não engasga o PDV)."""
    import time

    agora_m = time.monotonic()
    ultimo = getattr(toque_heartbeat, "_mono", 0.0)
    if ultimo and (agora_m - ultimo) < 25.0:
        return None
    toque_heartbeat._mono = agora_m  # type: ignore[attr-defined]
    obj = obter_ponte()
    obj.heartbeat_em = timezone.now()
    obj.save(update_fields=["heartbeat_em"])
    return obj


def atualizar_ponte(
    *,
    status: str,
    qr: str = "",
    numero: str = "",
    aviso: str = "",
    pairing_code: str = "",
) -> WhatsAppPonteEstadoAgro:
    st = (status or "").strip().lower()
    if st not in (
        WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO,
        WhatsAppPonteEstadoAgro.STATUS_QR,
        WhatsAppPonteEstadoAgro.STATUS_CONECTADO,
    ):
        st = WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO
    obj = obter_ponte()
    obj.status = st
    obj.heartbeat_em = timezone.now()
    if st == WhatsAppPonteEstadoAgro.STATUS_QR:
        obj.qr_data_url = (qr or "")[:200000]
    else:
        obj.qr_data_url = ""
    if st == WhatsAppPonteEstadoAgro.STATUS_CONECTADO:
        if numero:
            obj.numero = str(numero).strip()[:32]
        obj.pairing_code = ""
    else:
        obj.numero = str(numero).strip()[:32] if numero else ""
        if pairing_code:
            obj.pairing_code = str(pairing_code).replace(" ", "")[:16]
        elif st == WhatsAppPonteEstadoAgro.STATUS_DESCONECTADO:
            obj.pairing_code = ""
    obj.aviso = (aviso or "")[:240]
    obj.save()
    return obj


def _mime_saida(m: WhatsAppMensagemAgro) -> str:
    name = (getattr(m.arquivo, "name", "") or "").lower()
    tipo = (m.tipo_midia or "").strip().lower()
    if tipo == "sticker":
        return "image/webp"
    if tipo == "image":
        if name.endswith(".png"):
            return "image/png"
        if name.endswith(".webp"):
            return "image/webp"
        return "image/jpeg"
    if tipo == "audio":
        if name.endswith(".webm"):
            return "audio/webm; codecs=opus"
        if name.endswith(".mp4") or name.endswith(".m4a"):
            return "audio/mp4"
        if name.endswith(".mp3"):
            return "audio/mpeg"
        return "audio/ogg; codecs=opus"
    return ""


def _arquivo_b64(m: WhatsAppMensagemAgro) -> str:
    if not m.arquivo:
        return ""
    try:
        fh = m.arquivo.open("rb")
        try:
            raw = fh.read()
        finally:
            fh.close()
    except Exception:
        return ""
    if not raw or len(raw) > MAX_SAIDA_MIDIA_BYTES:
        return ""
    return base64.b64encode(raw).decode("ascii")


def _jid_envio(conv: WhatsAppConversaAgro) -> str:
    """Zap cifra a sessão no @lid — mandar no telefone deixa o cliente em 'aguardando mensagem'."""
    lid = _jid_lid(getattr(conv, "jid_lid", "") or "") or _jid_lid(conv.jid)
    if lid:
        return lid
    return (conv.jid or "")[:80]


def listar_saida_pendente(limit: int = 20) -> list[dict]:
    """Reivindica msgs pendentes (lock via liberar_envio_em) — evita 2 pontes mandarem a mesma."""
    if zapi_modo_servico():
        return []
    lim = max(1, min(int(limit or 20), 50))
    agora = timezone.now()
    lock_ate = agora + timedelta(seconds=90)
    with transaction.atomic():
        qs = (
            WhatsAppMensagemAgro.objects.select_for_update(skip_locked=True)
            .select_related("conversa")
            .filter(pendente_envio=True, apagada=False)
            .filter(Q(liberar_envio_em__isnull=True) | Q(liberar_envio_em__lte=agora))
        )
        qs = qs.order_by("id")[:lim]
        rows = list(qs)
        if rows:
            WhatsAppMensagemAgro.objects.filter(pk__in=[m.pk for m in rows]).update(liberar_envio_em=lock_ate)
    out = []
    for m in rows:
        tipo = (m.tipo_midia or "").strip().lower()
        item = {
            "id": int(m.pk),
            "jid": _jid_envio(m.conversa),
            "jid_lid": _jid_lid(getattr(m.conversa, "jid_lid", "") or "") or _jid_lid(m.conversa.jid),
            "texto": m.texto or "",
            "tipo_midia": tipo,
            "mime": _mime_saida(m) if tipo else "",
            # Ponte baixa arquivo em /bridge/midia/ — b64 no poll inchava o JSON e engasgava o PDV
            "midia_b64": "",
            "reply_wa_id": (getattr(m, "reply_wa_id", None) or "")[:80],
            "reply_texto": (getattr(m, "reply_texto", None) or "")[:200],
        }
        out.append(item)
    return out


def _foto_url_local(conv: WhatsAppConversaAgro | None) -> str:
    """Só o arquivo guardado. O link da Z-API vence e não vai para a tela."""
    if conv is None or not getattr(conv, "foto_perfil", None) or not _foto_no_disco(conv):
        return ""
    return f"/api/atendimento-whatsapp/foto/{int(conv.pk)}/"


def _foto_no_disco(conv: WhatsAppConversaAgro) -> bool:
    arq = conv.foto_perfil
    nome = str(getattr(arq, "name", "") or "")
    if not nome:
        return False
    import time

    agora = time.monotonic()
    cache = getattr(_foto_no_disco, "_cache", None)
    if not isinstance(cache, dict):
        cache = {}
        _foto_no_disco._cache = cache  # type: ignore[attr-defined]
    hit = cache.get(nome)
    if isinstance(hit, tuple) and (agora - float(hit[0])) < 20.0:
        return bool(hit[1])
    try:
        ok = bool(arq.storage.exists(nome))
    except Exception:
        ok = False
    if len(cache) > 400:
        cache.clear()
    cache[nome] = (agora, ok)
    return ok


def lembrar_fotos_da_busca(itens: list[dict]) -> None:
    """A busca não pede foto. A foto entra na mensagem do cliente ou no envio da loja."""
    return


def listar_fotos_pendentes(*, limit: int = 25) -> list[dict]:
    """Não varre a lista. Devolve no máximo uma foto pedida na mensagem, se ainda não há arquivo."""
    if zapi_ativo():
        return []
    teto = 1
    try:
        teto = max(1, min(1, int(limit or 1)))
    except (TypeError, ValueError):
        teto = 1
    saida: list[dict] = []
    with _foto_ponte_lock:
        pendentes = list(_foto_ponte_fila)
    for pk in pendentes:
        if len(saida) >= teto:
            break
        conv = WhatsAppConversaAgro.objects.filter(pk=pk).first()
        if conv is None or _foto_no_disco(conv):
            with _foto_ponte_lock:
                _foto_ponte_na_fila.discard(pk)
                if pk in _foto_ponte_fila:
                    _foto_ponte_fila.remove(pk)
            continue
        saida.append(
            {
                "id": conv.pk,
                "jid": conv.jid or "",
                "telefone": conv.telefone or "",
                "jid_lid": conv.jid_lid or "",
            }
        )
    return saida


def _fechar_espera_envio_confirmado(msgs: list[WhatsAppMensagemAgro]) -> None:
    """A conversa só sai de A responder depois que o envio da loja foi aceito."""
    ignorar = {"reaction", "recado"}
    for m in msgs:
        if m.direcao != WhatsAppMensagemAgro.DIRECAO_OUT:
            continue
        if (m.tipo_midia or "").strip().lower() in ignorar:
            continue
        conv = WhatsAppConversaAgro.objects.filter(pk=m.conversa_id).first()
        if conv is None or conv.arquivada:
            continue
        pergunta_depois = (
            WhatsAppMensagemAgro.objects.filter(
                conversa_id=conv.pk,
                direcao=WhatsAppMensagemAgro.DIRECAO_IN,
                apagada=False,
                criado_em__gt=m.criado_em,
            )
            .exclude(tipo_midia__in=list(ignorar))
            .exists()
        )
        campos = _marcar_ultima_saida(conv, direcao=m.direcao, ack=1, zerar_nao_lidas=True)
        if not pergunta_depois and conv.aguardando_loja:
            conv.aguardando_loja = False
            campos.append("aguardando_loja")
        conv.save(update_fields=campos)


def marcar_enviadas(ids: list[int], *, erro: str = "", wa_id: str = "", ack: int = 1) -> int:
    if not ids:
        return 0
    agora = timezone.now()
    if erro:
        # Libera de novo após falha (outra ponte / retry em breve).
        return WhatsAppMensagemAgro.objects.filter(id__in=ids, pendente_envio=True).update(
            erro_envio=str(erro)[:200],
            liberar_envio_em=agora + timedelta(seconds=5),
        )
    pendentes = list(
        WhatsAppMensagemAgro.objects.filter(id__in=ids, pendente_envio=True).only(
            "id", "conversa_id", "direcao", "tipo_midia", "criado_em"
        )
    )
    campos = {
        "pendente_envio": False,
        "enviado_em": agora,
        "erro_envio": "",
        "liberar_envio_em": None,
        "ack": max(0, min(3, int(ack))),
    }
    wid = (wa_id or "").strip()[:80]
    if wid and len(ids) == 1:
        campos["wa_id"] = wid
    n = WhatsAppMensagemAgro.objects.filter(id__in=ids, pendente_envio=True).update(**campos)
    if n:
        _fechar_espera_envio_confirmado(pendentes)
    return n


def marcar_lidas(conversa_id: int) -> None:
    WhatsAppConversaAgro.objects.filter(pk=int(conversa_id)).update(nao_lidas=0)


def marcar_nao_lida(conversa_id: int) -> tuple[bool, str]:
    """Marca conversa como não lida (pontinho). Não mexe em aguardando_loja / Esperando."""
    try:
        cid = int(conversa_id)
    except (TypeError, ValueError):
        return False, "Conversa inválida."
    if cid <= 0:
        return False, "Conversa inválida."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=cid)
    except WhatsAppConversaAgro.DoesNotExist:
        return False, "Conversa não encontrada."
    if int(conv.nao_lidas or 0) < 1:
        conv.nao_lidas = 1
        conv.save(update_fields=["nao_lidas"])
    return True, ""


def _ultima_msg_para_arquivo(conv: WhatsAppConversaAgro) -> WhatsAppMensagemAgro | None:
    return (
        WhatsAppMensagemAgro.objects.filter(conversa=conv)
        .exclude(wa_id="")
        .order_by("-criado_em", "-id")
        .first()
    )


def _ultima_msg_recv_para_arquivo(conv: WhatsAppConversaAgro) -> WhatsAppMensagemAgro | None:
    """Última mensagem do cliente — Baileys MD usa no fim de lastMessages do archive."""
    return (
        WhatsAppMensagemAgro.objects.filter(
            conversa=conv, direcao=WhatsAppMensagemAgro.DIRECAO_IN
        )
        .exclude(wa_id="")
        .order_by("-criado_em", "-id")
        .first()
    )


def pedir_arquivar_zap(conversa_id: int, *, arquivar: bool) -> WhatsAppPontePedidoAgro | None:
    """Enfileira chatModify archive na ponte — celular e WhatsApp Web acompanham."""
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return None
    envio = _jid_envio(conv)
    if not envio:
        return None
    flag = bool(arquivar)
    recente = (
        WhatsAppPontePedidoAgro.objects.filter(
            tipo=WhatsAppPontePedidoAgro.TIPO_ARQUIVAR,
            jid=envio,
            status=WhatsAppPontePedidoAgro.STATUS_PENDENTE,
            criado_em__gte=timezone.now() - timedelta(seconds=12),
        )
        .order_by("-id")
        .first()
    )
    if recente:
        prev = recente.payload if isinstance(recente.payload, dict) else {}
        if bool(prev.get("arquivar")) is flag:
            return recente
    last = _ultima_msg_para_arquivo(conv)
    last_recv = _ultima_msg_recv_para_arquivo(conv)
    last_ts = int(last.criado_em.timestamp()) if last and last.criado_em else int(timezone.now().timestamp())
    recv_ts = (
        int(last_recv.criado_em.timestamp())
        if last_recv and last_recv.criado_em
        else 0
    )
    phone_jid = ""
    if (conv.jid or "").endswith("@s.whatsapp.net"):
        phone_jid = (conv.jid or "")[:80]
    elif getattr(conv, "telefone", None):
        try:
            phone_jid = (telefone_para_jid(str(conv.telefone)) or "")[:80]
        except Exception:
            phone_jid = ""
    return WhatsAppPontePedidoAgro.objects.create(
        tipo=WhatsAppPontePedidoAgro.TIPO_ARQUIVAR,
        jid=envio,
        payload={
            "arquivar": flag,
            "conversa_id": int(conv.pk),
            "jid_phone": phone_jid,
            "jid_lid": (_jid_lid(getattr(conv, "jid_lid", "") or "") or _jid_lid(conv.jid) or "")[:80],
            "last_wa_id": ((last.wa_id if last else "") or "")[:80],
            "last_from_me": bool(last and last.direcao != WhatsAppMensagemAgro.DIRECAO_IN),
            "last_ts": last_ts,
            "last_recv_wa_id": ((last_recv.wa_id if last_recv else "") or "")[:80],
            "last_recv_ts": recv_ts,
        },
    )


def _conversa_por_jid_ponte(
    *, jid: str = "", telefone: str = "", jid_lid: str = ""
) -> WhatsAppConversaAgro | None:
    lid = _jid_lid(jid_lid) or _jid_lid(jid)
    tel = _telefone_real(telefone) or _telefone_real(jid)
    phone_jid = telefone_para_jid(tel) if tel else ""
    jid_n = (phone_jid or (jid or "").strip())[:80]
    for j in (phone_jid, lid, jid_n):
        if not j:
            continue
        conv = WhatsAppConversaAgro.objects.filter(jid=j).first()
        if conv:
            return conv
    if lid:
        conv = WhatsAppConversaAgro.objects.filter(jid_lid=lid).first()
        if conv:
            return conv
    if tel:
        return WhatsAppConversaAgro.objects.filter(telefone=tel).first()
    return None


def aplicar_arquivo_zap(
    *,
    jid: str = "",
    telefone: str = "",
    jid_lid: str = "",
    arquivada: bool = False,
    operador: str = "",
) -> tuple[bool, str]:
    """Celular/Web arquivou ou desarquivou — espelha no Agro sem reenviar pedido à ponte."""
    conv = _conversa_por_jid_ponte(jid=jid, telefone=telefone, jid_lid=jid_lid)
    if conv is None:
        return False, "conversa_nao_encontrada"
    quer = bool(arquivada)
    if bool(getattr(conv, "arquivada", False)) is quer:
        return True, "igual"
    if quer:
        return arquivar_conversa(conv.pk, operador=operador or "WhatsApp", sync_zap=False)
    return reabrir_conversa(conv.pk, sync_zap=False)


def gravar_recado_interno(conversa_id: int, texto: str, *, autor: str = "") -> tuple:
    """Recado só da equipe. Não entra na fila da Z-API e não muda a prévia do cliente."""
    corpo = (texto or "").strip()
    if not corpo:
        return None, "Escreva o recado."
    try:
        cid = int(conversa_id)
    except (TypeError, ValueError):
        return None, "Conversa inválida."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=cid)
    except WhatsAppConversaAgro.DoesNotExist:
        return None, "Conversa não encontrada."
    if conv.arquivada:
        return None, "Conversa encerrada."
    m = WhatsAppMensagemAgro(
        conversa=conv,
        direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
        texto=corpo[:TEXTO_MAX],
        pendente_envio=False,
        autor_nome=(autor or "Equipe")[:120],
        tipo_midia="recado",
        ack=0,
    )
    m.save()
    return m, ""


def ciente_recado(mensagem_id: int, *, autor: str = "") -> tuple:
    """Marca quem deu Ok. A faixa continua no chat."""
    try:
        mid = int(mensagem_id)
    except (TypeError, ValueError):
        return None, "Recado inválido."
    try:
        m = WhatsAppMensagemAgro.objects.get(pk=mid, tipo_midia="recado", apagada=False)
    except WhatsAppMensagemAgro.DoesNotExist:
        return None, "Recado não encontrado."
    if not (m.reply_texto or "").strip():
        m.reply_texto = (autor or "Equipe")[:200]
        m.save(update_fields=["reply_texto"])
    return m, ""


def arquivar_conversa(
    conversa_id: int, *, operador: str = "", sync_zap: bool = True
) -> tuple[bool, str]:
    """✓ — arquiva (Resolvidas), zera não-lidas e espera. Opcional: pede archive no Zap."""
    try:
        cid = int(conversa_id)
    except (TypeError, ValueError):
        return False, "Conversa inválida."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=cid)
    except WhatsAppConversaAgro.DoesNotExist:
        return False, "Conversa não encontrada."
    ja = bool(getattr(conv, "arquivada", False))
    if not ja:
        conv.arquivada = True
        conv.arquivada_em = timezone.now()
        conv.arquivada_por = (operador or "")[:120]
        conv.aguardando_loja = False
        conv.nao_lidas = 0
        conv.save(
            update_fields=[
                "arquivada",
                "arquivada_em",
                "arquivada_por",
                "aguardando_loja",
                "nao_lidas",
            ]
        )
        WhatsAppMensagemAgro.objects.filter(conversa_id=cid, tipo_midia="recado").update(apagada=True)
    if sync_zap:
        try:
            pedir_arquivar_zap(cid, arquivar=True)
        except Exception:
            pass
    return True, ""


def reabrir_conversa(conversa_id: int, *, sync_zap: bool = True) -> tuple[bool, str]:
    """Tira da aba Resolvidas — volta para a loja que tinha (Fila/Centro/Vila)."""
    try:
        cid = int(conversa_id)
    except (TypeError, ValueError):
        return False, "Conversa inválida."
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=cid)
    except WhatsAppConversaAgro.DoesNotExist:
        return False, "Conversa não encontrada."
    if not conv.arquivada:
        return True, ""
    conv.arquivada = False
    conv.arquivada_em = None
    conv.arquivada_por = ""
    conv.save(update_fields=["arquivada", "arquivada_em", "arquivada_por"])
    if sync_zap:
        try:
            pedir_arquivar_zap(cid, arquivar=False)
        except Exception:
            pass
    return True, ""


def _desarquivar_por_atividade(conv: WhatsAppConversaAgro) -> list[str]:
    """Msg ao vivo (cliente ou loja no celular/Web) em conversa arquivada → Ativas.

    Não enfileira pedido na ponte: o próprio WhatsApp já desarquiva no aparelho.
    """
    if not getattr(conv, "arquivada", False):
        return []
    conv.arquivada = False
    conv.arquivada_em = None
    conv.arquivada_por = ""
    return ["arquivada", "arquivada_em", "arquivada_por"]


# Compat com testes / chamadas antigas
_desarquivar_por_msg_cliente = _desarquivar_por_atividade


def concluir_atendimento(conversa_id: int, *, operador: str = "") -> tuple[bool, str]:
    """Compat: ✓ agora arquiva (Resolvidas)."""
    return arquivar_conversa(conversa_id, operador=operador)


def _limpar_status_expirados() -> int:
    agora = timezone.now()
    n, _ = WhatsAppStatusAgro.objects.filter(expira_em__lt=agora).delete()
    return int(n or 0)


def serializar_status_item(s: WhatsAppStatusAgro) -> dict:
    criado = s.criado_em
    try:
        criado_l = timezone.localtime(criado) if criado else None
    except Exception:
        criado_l = criado
    return {
        "id": int(s.pk),
        "texto": s.texto or "",
        "tipo_midia": s.tipo_midia or "",
        "midia_url": f"/api/atendimento-whatsapp/status/midia/{int(s.pk)}/" if s.arquivo else "",
        "hora": criado_l.strftime("%H:%M") if criado_l else "",
        "criado_em": criado.isoformat() if criado else "",
    }


def listar_status(*, limit_autores: int = 20) -> list[dict]:
    """Agrupa status ativos por contato (mais recente primeiro)."""
    _limpar_status_expirados()
    agora = timezone.now()
    lim = max(1, min(int(limit_autores or 20), 40))
    rows = list(
        WhatsAppStatusAgro.objects.filter(expira_em__gte=agora)
        .exclude(autor_jid="preview-citacao")
        .order_by("-criado_em", "-id")[:120]
    )
    por_autor: dict[str, dict] = {}
    ordem: list[str] = []
    for s in rows:
        chave = (s.autor_jid or s.telefone or str(s.pk)).strip().lower()
        if not chave:
            continue
        if chave not in por_autor:
            if len(ordem) >= lim:
                continue
            ordem.append(chave)
            por_autor[chave] = {
                "autor_jid": s.autor_jid,
                "telefone": s.telefone or "",
                "nome": s.nome or "",
                "ultima_em": s.criado_em.isoformat() if s.criado_em else "",
                "itens": [],
            }
        bucket = por_autor[chave]
        if not bucket["nome"] and s.nome:
            bucket["nome"] = s.nome
        if not bucket["telefone"] and s.telefone:
            bucket["telefone"] = s.telefone
        bucket["itens"].append(serializar_status_item(s))
    out = []
    for chave in ordem:
        bucket = por_autor.get(chave)
        if not bucket or not bucket["itens"]:
            continue
        bucket["itens"].sort(key=lambda x: x.get("criado_em") or "")
        out.append(bucket)
    return out


def processar_status(
    *,
    jid: str,
    texto: str,
    nome: str = "",
    wa_id: str = "",
    ts=None,
    tipo_midia: str = "",
    midia_b64: str = "",
    mime: str = "",
    nome_arquivo: str = "",
    telefone: str = "",
    jid_lid: str = "",
) -> tuple[WhatsAppStatusAgro | None, str]:
    jid_n = (jid or "").strip()
    lid = _jid_lid(jid_lid) or _jid_lid(jid_n)
    tel_limpo = _telefone_real(telefone) or _telefone_real(jid_n)
    if lid and not tel_limpo:
        pares = _mapa_lid_disco()
        tel_limpo = _telefone_real(str(pares.get(lid) or pares.get(jid_n) or ""))
    tel_extra = telefone_para_jid(tel_limpo) if tel_limpo else ""
    if tel_extra:
        jid_n = tel_extra
    elif lid and not jid_eh_chat_privado(jid_n):
        jid_n = lid
    if not jid_eh_chat_privado(jid_n) and not lid:
        return None, "ignorado"

    t = str(texto or "").strip()
    tipo_n = (tipo_midia or "").strip().lower()[:16]
    if not t and not tipo_n:
        return None, "ignorado"
    if not tipo_n and t:
        tipo_n = "text"
    t = t[:TEXTO_MAX]
    wa = (wa_id or "").strip()[:80]
    if wa and WhatsAppStatusAgro.objects.filter(wa_id=wa).exists():
        return None, "duplicada"

    quando = _ts_aware(ts)
    if (timezone.now() - quando).total_seconds() > STATUS_HORAS * 3600:
        return None, "ignorado"

    expira = quando + timedelta(hours=STATUS_HORAS)
    if expira <= timezone.now():
        return None, "ignorado"

    nome_n = (nome or "").strip()[:120]
    if not nome_n and tel_limpo:
        ag = WhatsAppAgendaContatoAgro.objects.filter(
            Q(telefone__endswith=tel_limpo[-10:]) | Q(jid=jid_n)
        ).first()
        if ag and ag.nome:
            nome_n = ag.nome[:120]
    if not nome_n and tel_limpo:
        rec = _cadastro_ficha_por_telefone(tel_limpo)
        if isinstance(rec, dict) and rec.get("nome"):
            nome_n = str(rec.get("nome") or "")[:120]

    st = WhatsAppStatusAgro(
        autor_jid=jid_n[:80],
        telefone=(tel_limpo or "")[:32],
        nome=nome_n,
        jid_lid=(lid or "")[:80],
        wa_id=wa,
        texto=t,
        tipo_midia=tipo_n,
        criado_em=quando,
        expira_em=expira,
    )
    if midia_b64 or tipo_n in ("image", "video"):
        err = anexar_midia(
            st,  # type: ignore[arg-type]
            tipo_midia=tipo_n,
            midia_b64=midia_b64,
            mime=mime,
            nome_arquivo=nome_arquivo,
        )
        if err:
            return None, err
    st.save()
    return st, ""


def gravar_foto_perfil(
    *,
    jid: str = "",
    telefone: str = "",
    jid_lid: str = "",
    midia_b64: str = "",
    mime: str = "",
    forcar: bool = False,
) -> tuple[bool, str]:
    """Salva foto de perfil do Zap na conversa existente (não cria chat novo)."""
    jid_n = (jid or "").strip()
    lid = _jid_lid(jid_lid) or _jid_lid(jid_n)
    tel_limpo = _telefone_real(telefone) or _telefone_real(jid_n)
    tel_extra = telefone_para_jid(tel_limpo) if tel_limpo else ""
    if tel_extra:
        jid_n = tel_extra
    elif lid and not jid_eh_chat_privado(jid_n):
        jid_n = lid
    if not jid_eh_chat_privado(jid_n) and not lid:
        return False, "ignorado"
    raw, err = _b64_para_bytes(midia_b64, teto=MAX_MIDIA_BYTES)
    if err:
        return False, err
    if not raw:
        return False, "Arquivo vazio."
    qs = WhatsAppConversaAgro.objects.all()
    conv = None
    if jid_n:
        conv = qs.filter(jid=jid_n).first()
    if conv is None and lid:
        conv = qs.filter(jid_lid=lid).first() or qs.filter(jid=lid).first()
    if conv is None and tel_limpo:
        conv = qs.filter(telefone__endswith=tel_limpo[-10:]).order_by("-ultima_em", "-id").first()
    if conv is None:
        return False, "sem_conversa"
    if (
        not forcar
        and conv.foto_perfil
        and conv.foto_em
        and timezone.now() - conv.foto_em < timedelta(days=7)
        and _foto_no_disco(conv)
    ):
        return True, "recente"
    ext = ".jpg"
    mime_l = (mime or "").lower()
    if "png" in mime_l:
        ext = ".png"
    elif "webp" in mime_l:
        ext = ".webp"
    fname = f"pp_{uuid.uuid4().hex[:14]}{ext}"
    if conv.foto_perfil:
        try:
            conv.foto_perfil.delete(save=False)
        except Exception:
            pass
    conv.foto_perfil.save(fname, ContentFile(raw), save=False)
    cache_foto = getattr(_foto_no_disco, "_cache", None)
    if isinstance(cache_foto, dict):
        cache_foto.clear()
    conv.foto_em = timezone.now()
    campos = ["foto_perfil", "foto_em"]
    if tel_limpo and not conv.telefone:
        conv.telefone = tel_limpo[:32]
        campos.append("telefone")
    if lid and not conv.jid_lid:
        conv.jid_lid = lid
        campos.append("jid_lid")
    conv.save(update_fields=campos)
    return True, ""


_FOTO_ZAPI_ESPERA_FALHA = 10 * 60
_foto_zapi_lock = threading.Lock()
_foto_zapi_fila: list[int] = []
_foto_zapi_na_fila: set[int] = set()
_foto_zapi_falhou_em: dict[int, float] = {}
_foto_zapi_rodando = False


def _contato_foto_zapi(conv: WhatsAppConversaAgro) -> str:
    tel = _telefone_real(conv.telefone) or _telefone_real(conv.jid)
    if tel:
        return tel
    lid = _jid_lid(conv.jid_lid or "") or _jid_lid(conv.jid or "")
    return lid


def _mime_foto_bytes(raw: bytes) -> str:
    if raw.startswith(b"\x89PNG"):
        return "image/png"
    if raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    return "image/jpeg"


def guardar_foto_perfil_zapi(conversa_id: int) -> tuple[bool, str]:
    """Pede uma foto na Z-API, baixa o arquivo e guarda. O link não fica na tela."""
    if not zapi_ativo():
        return False, "z-api desligada"
    try:
        conv = WhatsAppConversaAgro.objects.get(pk=int(conversa_id))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError):
        return False, "sem_conversa"
    if _foto_no_disco(conv):
        return True, "ja_tem"
    contato = _contato_foto_zapi(conv)
    if not contato:
        return False, "sem_contato"
    _url, canal, _secret, _numero, _token = zapi_cfg()
    if not canal:
        return False, "z-api desligada"
    caminho = (
        "/v1/channels/"
        + urllib.parse.quote(canal, safe="")
        + "/contacts/"
        + urllib.parse.quote(contato, safe="")
        + "/photo"
    )
    code, data = _zapi_get(caminho)
    if code != 200:
        return False, "z-api"
    link = _url_https(data.get("photoUrl") if isinstance(data, dict) else "")
    if not link:
        return False, "sem_foto"
    bruto = _baixar_https_bytes(link)
    if not bruto or len(bruto) > 2_500_000:
        return False, "arquivo"
    b64 = base64.b64encode(bruto).decode("ascii")
    return gravar_foto_perfil(
        jid=conv.jid or "",
        telefone=conv.telefone or "",
        jid_lid=conv.jid_lid or "",
        midia_b64=b64,
        mime=_mime_foto_bytes(bruto),
        forcar=True,
    )


def _rodar_fila_foto_zapi() -> None:
    global _foto_zapi_rodando
    from django.db import close_old_connections

    while True:
        with _foto_zapi_lock:
            if not _foto_zapi_fila:
                _foto_zapi_rodando = False
                return
            pk = _foto_zapi_fila.pop(0)
        close_old_connections()
        ok = False
        try:
            ok, _err = guardar_foto_perfil_zapi(pk)
        except Exception:
            ok = False
        finally:
            close_old_connections()
        with _foto_zapi_lock:
            _foto_zapi_na_fila.discard(pk)
            if ok:
                _foto_zapi_falhou_em.pop(pk, None)
            else:
                _foto_zapi_falhou_em[pk] = _tempo.monotonic()


_foto_ponte_lock = threading.Lock()
_foto_ponte_fila: list[int] = []
_foto_ponte_na_fila: set[int] = set()


def agendar_foto_do_contato(conv: WhatsAppConversaAgro | None) -> None:
    """Pede uma foto se ainda não houver arquivo. Z-API quando ligada; senão a ponte."""
    if conv is None or _foto_no_disco(conv):
        return
    if zapi_ativo():
        agendar_foto_perfil_zapi(conv)
        return
    try:
        pk = int(conv.pk)
    except (TypeError, ValueError):
        return
    with _foto_ponte_lock:
        if pk in _foto_ponte_na_fila:
            return
        _foto_ponte_na_fila.add(pk)
        _foto_ponte_fila.append(pk)


def agendar_foto_perfil_zapi(conv: WhatsAppConversaAgro | None) -> None:
    """Uma foto por vez, só se ainda não houver arquivo guardado."""
    global _foto_zapi_rodando
    if conv is None or not zapi_ativo():
        return
    if _foto_no_disco(conv):
        return
    try:
        pk = int(conv.pk)
    except (TypeError, ValueError):
        return
    agora = _tempo.monotonic()
    with _foto_zapi_lock:
        falhou = float(_foto_zapi_falhou_em.get(pk) or 0)
        if falhou and (agora - falhou) < _FOTO_ZAPI_ESPERA_FALHA:
            return
        if pk in _foto_zapi_na_fila:
            return
        _foto_zapi_na_fila.add(pk)
        _foto_zapi_fila.append(pk)
        if _foto_zapi_rodando:
            return
        _foto_zapi_rodando = True
    threading.Thread(target=_rodar_fila_foto_zapi, daemon=True).start()


def esperar_fila_foto_zapi(*, timeout: float = 8.0) -> None:
    """Só para prova: espera a fila de uma foto por vez esvaziar."""
    fim = _tempo.monotonic() + max(0.2, float(timeout or 0))
    while _tempo.monotonic() < fim:
        with _foto_zapi_lock:
            parado = (not _foto_zapi_rodando) and (not _foto_zapi_fila)
        if parado:
            return
        _tempo.sleep(0.05)


_processar_entrada_gravar = processar_entrada


def processar_entrada(*args, **kwargs):
    msg, err = _processar_entrada_gravar(*args, **kwargs)
    if (
        msg is not None
        and not kwargs.get("de_mim")
        and not kwargs.get("historico")
        and err != "duplicada"
    ):
        quando = getattr(msg, "criado_em", None)
        recente = True
        if quando is not None:
            try:
                recente = (timezone.now() - quando).total_seconds() <= BOT_AO_VIVO_SEG
            except Exception:
                recente = True
        if recente:
            try:
                agendar_foto_do_contato(getattr(msg, "conversa", None))
            except Exception:
                pass
    elif (
        msg is not None
        and kwargs.get("de_mim")
        and not kwargs.get("historico")
        and err != "duplicada"
    ):
        try:
            agendar_foto_do_contato(getattr(msg, "conversa", None))
        except Exception:
            pass
    return msg, err

