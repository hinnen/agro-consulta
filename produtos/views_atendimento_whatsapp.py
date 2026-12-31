"""Tela e APIs — atendimento WhatsApp (Centro / Vila)."""
from __future__ import annotations

import gzip
import json
import logging
import os
import threading
from pathlib import Path

from django.contrib.auth.decorators import login_required
from django.db import close_old_connections
from django.http import FileResponse, Http404, HttpResponse, JsonResponse
from django.shortcuts import redirect, render
from django.views.decorators.csrf import csrf_exempt, ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_POST, require_http_methods

from produtos.atendimento_whatsapp_bot_config import (
    BOT_DEFAULT,
    avisos_bot,
    carregar_bot,
    resetar_bot,
    salvar_bot,
    textos_aviso_para_tela,
)
from produtos.atendimento_whatsapp_util import (
    atualizar_ponte,
    abrir_conversa_busca,
    abrir_conversa_saida,
    buscar_contatos_envio,
    contar_esperando,
    contar_nao_lidas,
    definir_loja,
    enviar_loja,
    agir_conversas_lote,
    excluir_conversa,
    excluir_todas_conversas,
    ficha_contato_conversa,
    transferir_conversa,
    gravar_recado_interno,
    ciente_recado,
    entradas_de_evolution,
    entradas_de_zapi,
    reacoes_de_zapi,
    receber_reacoes_zapi,
    status_de_zapi,
    gravar_agenda_zap,
    importar_agenda_vcard,
    listar_conversas,
    favoritar_figurinha,
    listar_figurinhas,
    listar_mensagens,
    listar_pedidos_pendentes,
    listar_saida_pendente,
    listar_fotos_pendentes,
    marcar_enviadas,
    marcar_lidas,
    marcar_nao_lida,
    arquivar_conversa,
    reabrir_conversa,
    aplicar_arquivo_zap,
    marcar_pedido,
    pedir_agenda_zap,
    pedir_apagar_mensagem,
    pedir_codigo_pareamento,
    pedir_historico_conversa,
    pedir_trocar_whatsapp,
    processar_entrada,
    evo_ativo,
    zapi_ativo,
    processar_status,
    gravar_foto_perfil,
    aplicar_mapa_lid,
    aplicar_ack_wa,
    aplicar_reacao_wa,
    marcar_digitando,
    reagir_loja,
    listar_status,
    serializar_conversa,
    serializar_mensagem,
    serializar_ponte,
    token_ponte_ok,
    toque_heartbeat,
)
from produtos.models import WhatsAppConversaAgro, WhatsAppMensagemAgro, WhatsAppStatusAgro

logger = logging.getLogger(__name__)
# Uma gravação por vez, fora do pedido HTTP. O clique na conversa não espera o fiado.
_entrada_fila = threading.Lock()


def _json_body(request) -> dict | None:
    try:
        bruto = request.body or b""
        if (request.headers.get("Content-Encoding") or "").lower() == "gzip" or bruto[:2] == b"\x1f\x8b":
            bruto = gzip.decompress(bruto)
        raw = bruto.decode("utf-8") or "{}"
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _bridge_forbidden():
    return JsonResponse({"ok": False, "erro": "Ponte não autorizada."}, status=403)


def _signer_pin_zap():
    from django.conf import settings
    from django.core.signing import TimestampSigner

    key = (getattr(settings, "AGRO_WA_PIN_HANDOFF_KEY", "") or "").strip() or settings.SECRET_KEY
    return TimestampSigner(key=key, salt="agro-wa-pin-v1")


def emitir_entrada_pin_zap(request) -> str:
    """Bilhete curto para o Zap abrir já no PIN deste computador. Só se o PIN do PDV ainda vale."""
    from produtos.pdv_transf_loja_util import peek_operador_pdv

    ok, nome = peek_operador_pdv(request)
    if not ok or not nome:
        return ""
    uid = request.session.get("pdv_operador_user_id") or 0
    return _signer_pin_zap().sign(f"{nome[:120]}|{int(uid)}")


def aplicar_entrada_pin_zap(request, token: str) -> str:
    from django.core.signing import BadSignature, SignatureExpired

    from produtos.pdv_transf_loja_util import marcar_operador_pdv_fresco

    bruto = (token or "").strip()
    if not bruto:
        return ""
    try:
        payload = _signer_pin_zap().unsign(bruto, max_age=90)
    except (BadSignature, SignatureExpired):
        return ""
    nome, _, uid = str(payload).partition("|")
    nome = nome.strip()[:120]
    if not nome:
        return ""
    request.session["pdv_operador_nome"] = nome
    try:
        request.session["pdv_operador_user_id"] = int(uid or 0) or None
    except (TypeError, ValueError):
        request.session.pop("pdv_operador_user_id", None)
    if not request.session.get("pdv_operador_user_id"):
        request.session.pop("pdv_operador_user_id", None)
    marcar_operador_pdv_fresco(request)
    request.session.modified = True
    return nome


def _autor_wa(request, data: dict | None = None) -> str:
    """Quem assina a mensagem: PIN fresco na loja; no ensaio basta login Django."""
    from produtos.atendimento_whatsapp_util import modo_ensaio_whatsapp, sincronizar_operador_ensaio
    from produtos.pdv_transf_loja_util import resolver_operador_pdv

    data = data if isinstance(data, dict) else {}
    pin = str(data.get("pin") or data.get("pin_operador") or "").strip()
    if pin:
        ok, label, _user, _err = resolver_operador_pdv(request, pin)
        if ok and label:
            return label[:120]
    if modo_ensaio_whatsapp(request):
        rot = sincronizar_operador_ensaio(request)
        if rot:
            return rot
    ok, label, _user, _err = resolver_operador_pdv(request, "")
    if ok and label:
        return label[:120]
    return (getattr(request, "agro_wa_sistapp_operador", "") or "")[:120]


def login_required_zap_api(view_func):
    """APIs Zap: 401 JSON (evita redirect HTML /entrar/ que o fetchJson chama de «sessão expirada»)."""
    from functools import wraps

    @wraps(view_func)
    def wrapper(request, *args, **kwargs):
        if not getattr(request, "user", None) or not request.user.is_authenticated:
            return JsonResponse(
                {"ok": False, "erro": "Faça login em /entrar/.", "precisa_login": True},
                status=401,
            )
        return view_func(request, *args, **kwargs)

    return wrapper


@login_required(login_url="/entrar/")
@ensure_csrf_cookie
def atendimento_whatsapp_view(request):
    aplicar_entrada_pin_zap(request, request.GET.get("entrada") or "")
    from produtos.atendimento_whatsapp_util import modo_ensaio_whatsapp, sincronizar_operador_ensaio

    ensaio = modo_ensaio_whatsapp(request)
    op_ensaio = sincronizar_operador_ensaio(request) if ensaio else ""
    ctx = {"zap_ensaio_pc": ensaio, "operador_ensaio": op_ensaio}
    return render(request, "produtos/atendimento_whatsapp.html", ctx)


@login_required_zap_api
def api_pdv_zap_entrada(request):
    if request.method != "POST":
        return JsonResponse({"ok": False, "erro": "Use POST."}, status=405)
    token = emitir_entrada_pin_zap(request)
    if not token:
        return JsonResponse(
            {"ok": False, "erro": "Digite o PIN no PDV antes de abrir o Zap.", "precisa_pin": True},
            status=403,
        )
    return JsonResponse({"ok": True, "entrada": token})


def _wa_pwa_icons(request):
    icon_192 = "/static/produtos/pwa/zap-loja-192.png?v=s3"
    icon_512 = "/static/produtos/pwa/zap-loja-512.png?v=s3"
    return [
        {"src": icon_192, "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": icon_512, "sizes": "512x512", "type": "image/png", "purpose": "any"},
        {"src": icon_512, "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
    ]


def _wa_pwa_sw_js() -> str:
    return (
        "self.addEventListener('install',function(e){self.skipWaiting();});\n"
        "self.addEventListener('activate',function(e){e.waitUntil(self.clients.claim());});\n"
        "self.addEventListener('fetch',function(){});\n"
        "self.addEventListener('message',function(e){\n"
        "  var d=e.data||{};\n"
        "  if(d.tipo!=='aviso')return;\n"
        "  var titulo=String(d.title||'Zap loja').slice(0,80);\n"
        "  var corpo=String(d.body||'Mensagem nova').slice(0,180);\n"
        "  self.registration.showNotification(titulo,{body:corpo,silent:true,tag:'zap-loja',renotify:true,data:{conv:d.conv||''}});\n"
        "});\n"
        "self.addEventListener('notificationclick',function(e){\n"
        "  e.notification.close();\n"
        "  e.waitUntil(self.clients.matchAll({type:'window',includeUncontrolled:true}).then(function(cs){\n"
        "    for(var i=0;i<cs.length;i++){if(cs[i].focus)return cs[i].focus();}\n"
        "    if(self.clients.openWindow)return self.clients.openWindow('/atendimento-whatsapp/celular/');\n"
        "  }));\n"
        "});\n"
    )


def atendimento_whatsapp_pc_icone(request, tam):
    """Ícone dentro do endereço do Zap. Sem transparência: o Windows troca por uma letra."""
    if tam not in ("192", "512"):
        raise Http404()
    arq = Path(__file__).resolve().parent / "static" / "produtos" / "pwa" / f"zap-loja-win-{tam}.png"
    if not arq.is_file():
        raise Http404()
    resp = HttpResponse(arq.read_bytes(), content_type="image/png")
    resp["Cache-Control"] = "no-store"
    return resp


def atendimento_whatsapp_pc_manifest(request):
    """Manifest PWA do Zap no PC (versão web — Chrome «Instalar app»)."""
    icons = [
        {"src": f"/static/produtos/pwa/zap-verde-{tam}.png", "sizes": f"{tam}x{tam}", "type": "image/png", "purpose": "any"}
        for tam in (48, 96, 144, 192, 256, 512)
    ]
    payload = {
        "id": "/atendimento-whatsapp/",
        "name": "Zap loja",
        "short_name": "Zap loja",
        "description": "SisVale WhatsApp — atendimento Centro e Vila (computador)",
        "start_url": "/atendimento-whatsapp/",
        "scope": "/atendimento-whatsapp/",
        "display": "standalone",
        "display_override": ["standalone", "minimal-ui", "browser"],
        "orientation": "any",
        "lang": "pt-BR",
        "dir": "ltr",
        "background_color": "#0f172a",
        "theme_color": "#075E54",
        "icons": icons,
    }
    resp = JsonResponse(payload)
    resp["Content-Type"] = "application/manifest+json"
    resp["Cache-Control"] = "public, max-age=300"
    return resp


def atendimento_whatsapp_pc_sw(request):
    """SW mínimo — instala no PC. Rede nas APIs; não guarda conversa."""
    resp = HttpResponse(_wa_pwa_sw_js(), content_type="text/javascript; charset=utf-8")
    resp["Service-Worker-Allowed"] = "/atendimento-whatsapp/"
    resp["Cache-Control"] = "no-cache"
    return resp


def atendimento_whatsapp_celular_manifest(request):
    """Manifest PWA do Zap loja (público — Chrome baixa sem login)."""
    payload = {
        "id": "/atendimento-whatsapp/celular/",
        "name": "Zap loja",
        "short_name": "Zap loja",
        "description": "SisVale WhatsApp — atendimento Centro e Vila",
        "start_url": "/atendimento-whatsapp/celular/",
        "scope": "/atendimento-whatsapp/celular/",
        "display": "standalone",
        "display_override": ["standalone", "minimal-ui"],
        "orientation": "portrait",
        "lang": "pt-BR",
        "dir": "ltr",
        "background_color": "#075E54",
        "theme_color": "#128C7E",
        "icons": _wa_pwa_icons(request),
    }
    resp = JsonResponse(payload)
    resp["Content-Type"] = "application/manifest+json"
    return resp


def atendimento_whatsapp_celular_sw(request):
    """SW mínimo — instala no celular. Rede nas APIs; não guarda conversa."""
    resp = HttpResponse(_wa_pwa_sw_js(), content_type="text/javascript; charset=utf-8")
    resp["Service-Worker-Allowed"] = "/atendimento-whatsapp/celular/"
    resp["Cache-Control"] = "no-cache"
    return resp


@require_http_methods(["GET", "POST"])
@ensure_csrf_cookie
def atendimento_whatsapp_celular_login_view(request):
    """Página só de entrar no Zap do celular. Fora do aplicativo, para a senha ficar guardada."""
    from django.contrib.auth import authenticate, login

    if request.user.is_authenticated:
        return redirect("/atendimento-whatsapp/celular/")
    erro = ""
    if request.method == "POST":
        username = (request.POST.get("username") or "").strip()
        password = (request.POST.get("password") or "").strip()
        user = authenticate(request, username=username, password=password)
        if user is None and username.lower() != username:
            user = authenticate(request, username=username.lower(), password=password)
        if user is not None and getattr(user, "is_active", False):
            login(request, user)
            return redirect("/atendimento-whatsapp/celular/")
        erro = "Usuário ou senha não entrou."
    resp = render(
        request,
        "produtos/atendimento_whatsapp_celular_login.html",
        {"erro": erro, "username": (request.POST.get("username") or "").strip()},
    )
    resp["Cache-Control"] = "no-store"
    return resp


def atendimento_whatsapp_celular_instalar_view(request):
    """Página só com o botão de instalar. Não abre o Zap."""
    resp = render(request, "produtos/atendimento_whatsapp_celular_instalar.html", {})
    resp["Cache-Control"] = "no-store"
    return resp


def atendimento_whatsapp_celular_view(request):
    if not request.user.is_authenticated:
        return redirect("/atendimento-whatsapp/celular/login/")
    destaque = (request.GET.get("sistapp") or "").strip() in ("1", "true", "sim", "yes")
    from produtos.atendimento_whatsapp_util import modo_ensaio_whatsapp

    ensaio = modo_ensaio_whatsapp(request)
    resp = render(
        request,
        "produtos/atendimento_whatsapp_celular.html",
        {
            "wa_pwa_destaque": destaque,
            "wa_sistapp": destaque,
            "zap_ensaio_pc": ensaio,
        },
    )
    resp["Cache-Control"] = "no-store"
    return resp


@login_required(login_url="/entrar/")
def atendimento_whatsapp_bot_view(request):
    return render(request, "produtos/atendimento_whatsapp_bot.html", {})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_bot_get(request):
    bot = textos_aviso_para_tela(carregar_bot())
    return JsonResponse({"ok": True, "bot": bot, "padrao": BOT_DEFAULT, "avisos": avisos_bot(bot)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_bot_salvar(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    autor = _autor_wa(request, data)
    try:
        if "tempos_fila" in data:
            from produtos.atendimento_whatsapp_bot_config import salvar_tempos_fila

            bot = textos_aviso_para_tela(salvar_tempos_fila(data["tempos_fila"], usuario=autor))
            return JsonResponse({"ok": True, "bot": bot, "avisos": avisos_bot(bot)})
        if data.get("reset"):
            bot = textos_aviso_para_tela(resetar_bot(usuario=autor))
            _parar_audio_se_desligado(bot)
            return JsonResponse({"ok": True, "bot": bot, "avisos": avisos_bot(bot)})
        payload = data.get("bot") if isinstance(data.get("bot"), dict) else data
        bot = textos_aviso_para_tela(salvar_bot(payload, usuario=autor))
        _parar_audio_se_desligado(bot)
        return JsonResponse({"ok": True, "bot": bot, "avisos": avisos_bot(bot)})
    except ValueError as exc:
        return JsonResponse({"ok": False, "erro": str(exc)}, status=400)
    except Exception as exc:
        return JsonResponse({"ok": False, "erro": f"Não salvou: {exc}"}, status=500)



def _parar_audio_se_desligado(bot: dict) -> None:
    from produtos.atendimento_whatsapp_audio_texto import pedir_parada
    from produtos.atendimento_whatsapp_recursos import recurso_on

    if not recurso_on(bot, "feat_audio_texto"):
        pedir_parada()


def _id_audio_texto(cfg: dict) -> int:
    from produtos.atendimento_whatsapp_audio_texto import id_em_curso
    from produtos.atendimento_whatsapp_recursos import recurso_on

    if not recurso_on(cfg, "feat_audio_texto"):
        return 0
    return id_em_curso()


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_estado(request):
    from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve, cfg_flag
    from produtos.atendimento_whatsapp_recursos import flags_recursos

    cfg = carregar_bot_leve()
    return JsonResponse(
        {
            "ok": True,
            "ponte": serializar_ponte(),
            "nao_lidas": contar_nao_lidas(),
            "esperando": contar_esperando(cfg),
            "bot": {
                "separar_lojas": cfg_flag(cfg, "separar_lojas"),
                "fila_atencao_min": cfg["fila_atencao_min"],
                "fila_apoio_min": cfg["fila_apoio_min"],
                "contar_so_expediente": cfg["contar_so_expediente"],
                "expediente_compartilhado": cfg["expediente_compartilhado"],
                "pausar_lembrete_fora": cfg["pausar_lembrete_fora"],
                "xfer_avisar_cliente": cfg_flag(cfg, "xfer_avisar_cliente", default=True),
            },
            "recursos": flags_recursos(cfg),
            "respostas_prontas": str(cfg.get("respostas_prontas") or ""),
            "audio_texto_id": _id_audio_texto(cfg),
        }
    )


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_conversas(request):
    loja = (request.GET.get("loja") or "").strip().lower()
    try:
        limit = int(request.GET.get("limit") or 80)
    except (TypeError, ValueError):
        limit = 80
    from produtos.atendimento_whatsapp_fila import chave_digitacao, digitacoes

    try:
        offset = min(2**31 - 1, max(0, int(request.GET.get("offset") or 0)))
    except (TypeError, ValueError):
        offset = 0
    rows = listar_conversas(loja=loja, limit=limit, offset=offset)
    sinais = digitacoes([row["id"] for row in rows])
    for row in rows:
        row["equipe"] = sinais.get(chave_digitacao(row["id"]))
    return JsonResponse({"ok": True, "conversas": rows})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_digitacao(request):
    from produtos.atendimento_whatsapp_fila import sinalizar_digitacao
    from produtos.models import WhatsAppConversaAgro
    from produtos.pdv_transf_loja_util import peek_operador_pdv

    data = _json_body(request)
    if not isinstance(data, dict):
        return JsonResponse({"ok": False}, status=400)
    cid, aba = data.get("conversa_id"), data.get("aba")
    if type(cid) is not int or not 0 < cid < 2**63 or not isinstance(aba, str) or not 8 <= len(aba) <= 64:
        return JsonResponse({"ok": False}, status=400)
    if not WhatsAppConversaAgro.objects.filter(pk=cid, arquivada=False).exists():
        return JsonResponse({"ok": False}, status=404)
    _, operador = peek_operador_pdv(request)
    nome = operador or getattr(request, "agro_wa_sistapp_operador", "") or "Outro atendente"
    sinalizar_digitacao(cid, aba, nome[:40])
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_mensagens(request):
    try:
        cid = int(request.GET.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    if cid <= 0:
        return JsonResponse({"ok": False, "erro": "Conversa inválida."}, status=400)
    try:
        after_id = int(request.GET.get("after_id") or 0)
    except (TypeError, ValueError):
        after_id = 0
    try:
        limit = int(request.GET.get("limit") or 120)
    except (TypeError, ValueError):
        limit = 120
    ids_raw = (request.GET.get("ids") or "").strip()
    if ids_raw:
        from produtos.atendimento_whatsapp_audio_texto import abandonados_entre, id_em_curso
        from produtos.models import WhatsAppMensagemAgro

        ids = []
        for parte in ids_raw.split(",")[:8]:
            try:
                n = int(parte)
            except (TypeError, ValueError):
                continue
            if n > 0:
                ids.append(n)
        rows = []
        if ids:
            qs = WhatsAppMensagemAgro.objects.filter(conversa_id=cid, pk__in=ids).order_by("id")
            rows = [serializar_mensagem(m) for m in qs]
        return JsonResponse(
            {
                "ok": True,
                "mensagens": rows,
                "audio_texto_id": id_em_curso(),
                "abandonados": abandonados_entre(ids),
            }
        )
    from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve
    from produtos.atendimento_whatsapp_fila import chave_digitacao, digitacoes

    return JsonResponse(
        {
            "ok": True,
            "equipe": digitacoes([cid]).get(chave_digitacao(cid)),
            "mensagens": listar_mensagens(conversa_id=cid, after_id=after_id, limit=limit),
            "audio_texto_id": _id_audio_texto(carregar_bot_leve()),
        }
    )


@login_required_zap_api
@require_POST
@ensure_csrf_cookie
def api_atendimento_whatsapp_enviar(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    from produtos.atendimento_whatsapp_util import modo_ensaio_whatsapp, sincronizar_operador_ensaio

    if modo_ensaio_whatsapp(request):
        sincronizar_operador_ensaio(request)
    autor = _autor_wa(request, data)
    if not autor:
        if modo_ensaio_whatsapp(request):
            return JsonResponse(
                {"ok": False, "erro": "Faça login no ensaio (127.0.0.1:8011) antes de enviar."},
                status=403,
            )
        return JsonResponse(
            {"ok": False, "erro": "Digite o PIN para atender.", "precisa_pin": True},
            status=403,
        )
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    try:
        reply_to = int(data.get("reply_to_id") or 0)
    except (TypeError, ValueError):
        reply_to = 0
    m, err = enviar_loja(
        conversa_id=cid,
        texto=data.get("texto") or "",
        autor=autor,
        tipo_midia=data.get("tipo_midia") or "",
        midia_b64=data.get("midia_b64") or "",
        mime=data.get("mime") or "",
        nome_arquivo=data.get("nome_arquivo") or "",
        reply_to_id=reply_to,
        figurinha_id=data.get("figurinha_id") or 0,
        loja_painel=data.get("loja_painel") or "",
    )
    if err or m is None:
        return JsonResponse({"ok": False, "erro": err or "Não enviou."}, status=400)
    return JsonResponse({"ok": True, "mensagem": serializar_mensagem(m), "loja": m.conversa.loja})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_favoritar_figurinha(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    ok, msg = favoritar_figurinha(data.get("mensagem_id") or 0)
    if not ok:
        return JsonResponse({"ok": False, "erro": msg}, status=400)
    return JsonResponse({"ok": True, "aviso": msg, "figurinhas": listar_figurinhas()})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_figurinhas(request):
    return JsonResponse({"ok": True, "figurinhas": listar_figurinhas()})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_figurinha(request, pk: int):
    from produtos.models import WhatsAppFigurinhaAgro

    fig = WhatsAppFigurinhaAgro.objects.filter(pk=int(pk)).first()
    if not fig:
        raise Http404("Figurinha não encontrada.")
    return _arquivo_midia_response(fig)


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_reagir(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    autor = _autor_wa(request, data)
    try:
        mid = int(data.get("mensagem_id") or 0)
    except (TypeError, ValueError):
        mid = 0
    alvo, err = reagir_loja(mensagem_id=mid, emoji=str(data.get("emoji") or ""), autor=autor)
    if err or alvo is None:
        return JsonResponse({"ok": False, "erro": err or "Não reagiu."}, status=400)
    return JsonResponse({"ok": True, "mensagem": serializar_mensagem(alvo)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_marcar_lida(request):
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or request.POST.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    if cid <= 0:
        return JsonResponse({"ok": False, "erro": "Conversa inválida."}, status=400)
    marcar_lidas(cid)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_marcar_nao_lida(request):
    """Só unread (pontinho). Não recoloca em Esperando se a loja já respondeu."""
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or request.POST.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    ok, err = marcar_nao_lida(cid)
    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Não marcou."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_definir_loja(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    conv, err = definir_loja(cid, data.get("loja") or "")
    if err or conv is None:
        return JsonResponse({"ok": False, "erro": err or "Não moveu."}, status=400)
    return JsonResponse({"ok": True, "conversa": serializar_conversa(conv)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_transferir(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    autor = _autor_wa(request, data)
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    from produtos.atendimento_whatsapp_util import resetar_escolha_loja

    destino = (data.get("loja") or "").strip().lower()
    if destino in ("reset", "pendente", "escolher"):
        conv, err = resetar_escolha_loja(cid, autor=autor)
    else:
        conv, err = transferir_conversa(
            cid, destino, autor=autor, nota=str(data.get("nota") or "")
        )
    if err or conv is None:
        return JsonResponse({"ok": False, "erro": err or "Não passou."}, status=400)
    return JsonResponse({"ok": True, "conversa": serializar_conversa(conv)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_recado(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    autor = _autor_wa(request, data) or getattr(request.user, "username", "") or "Equipe"
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    m, err = gravar_recado_interno(cid, data.get("texto") or "", autor=autor)
    if err or m is None:
        return JsonResponse({"ok": False, "erro": err or "Não gravou."}, status=400)
    return JsonResponse({"ok": True, "mensagem": serializar_mensagem(m)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_recado_ciente(request):
    data = _json_body(request) or {}
    try:
        mid = int(data.get("mensagem_id") or 0)
    except (TypeError, ValueError):
        mid = 0
    quem = _autor_wa(request, data) or getattr(request.user, "username", "") or "Equipe"
    m, err = ciente_recado(mid, autor=quem)
    if err or m is None:
        return JsonResponse({"ok": False, "erro": err or "Não marcou."}, status=400)
    return JsonResponse({"ok": True, "mensagem": serializar_mensagem(m)})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_contatos(request):
    q = (request.GET.get("q") or "").strip()
    return JsonResponse({"ok": True, "contatos": buscar_contatos_envio(q)})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_ficha(request):
    try:
        cid = int(request.GET.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    ficha, err = ficha_contato_conversa(cid)
    if err or ficha is None:
        return JsonResponse({"ok": False, "erro": err or "Não achou."}, status=404)
    return JsonResponse({"ok": True, "ficha": ficha})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_agenda_vcf(request):
    f = request.FILES.get("arquivo") or request.FILES.get("file") or request.FILES.get("vcf")
    if f is None:
        return JsonResponse({"ok": False, "erro": "Escolha o arquivo .vcf da agenda."}, status=400)
    if f.size and f.size > 8 * 1024 * 1024:
        return JsonResponse({"ok": False, "erro": "Arquivo grande demais (máx. 8 MB)."}, status=400)
    nome = (getattr(f, "name", "") or "").lower()
    if nome and not (nome.endswith(".vcf") or nome.endswith(".vcard")):
        return JsonResponse({"ok": False, "erro": "Use um arquivo .vcf (contatos do celular)."}, status=400)
    raw = f.read()
    texto = ""
    for enc in ("utf-8", "utf-8-sig", "latin-1"):
        try:
            texto = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if not texto.strip():
        return JsonResponse({"ok": False, "erro": "Arquivo vazio."}, status=400)
    if "BEGIN:VCARD" not in texto.upper():
        return JsonResponse({"ok": False, "erro": "Isso não parece um arquivo de contatos (.vcf)."}, status=400)
    out = importar_agenda_vcard(texto)
    return JsonResponse(
        {
            "ok": True,
            "lidos": int(out.get("lidos") or 0),
            "gravados": int(out.get("gravados") or 0),
            "aviso": "Pronto. Busque pelo nome na caixa de pesquisa.",
        }
    )


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_abrir(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    conv, err = abrir_conversa_busca(
        telefone=str(data.get("telefone") or ""),
        nome=str(data.get("nome") or ""),
        jid=str(data.get("jid") or ""),
    )
    if err or conv is None:
        return JsonResponse({"ok": False, "erro": err or "Não abriu."}, status=400)
    return JsonResponse({"ok": True, "conversa": serializar_conversa(conv)})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_novo(request):
    data = _json_body(request)
    if data is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    autor = _autor_wa(request, data)
    tel = str(data.get("telefone") or data.get("jid") or "")
    m, err = abrir_conversa_saida(
        telefone=tel,
        loja=str(data.get("loja") or ""),
        texto=str(data.get("texto") or ""),
        nome=str(data.get("nome") or ""),
        autor=autor,
    )
    if err or m is None:
        return JsonResponse({"ok": False, "erro": err or "Não enviou."}, status=400)
    return JsonResponse(
        {
            "ok": True,
            "mensagem": serializar_mensagem(m),
            "conversa": serializar_conversa(m.conversa),
        }
    )


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_agenda_zap(request):
    _p, err = pedir_agenda_zap()
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_historico(request):
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    _p, err = pedir_historico_conversa(cid)
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_excluir(request):
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    ok, err = excluir_conversa(cid)
    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Não apagou."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_lote(request):
    data = _json_body(request) or {}
    ids = data.get("ids")
    if not isinstance(ids, list):
        ids = []
    n, err = agir_conversas_lote(ids, data.get("acao") or "", operador=_autor_wa(request, data))
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True, "feitos": n})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_excluir_todas(request):
    n = excluir_todas_conversas()
    return JsonResponse({"ok": True, "apagadas": n})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_apagar_mensagem(request):
    data = _json_body(request) or {}
    try:
        mid = int(data.get("mensagem_id") or 0)
    except (TypeError, ValueError):
        mid = 0
    ok, err = pedir_apagar_mensagem(mid)
    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Não apagou."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_concluir(request):
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    autor = _autor_wa(request, data)
    ok, err = arquivar_conversa(cid, operador=autor)
    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Não arquivou."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_reabrir(request):
    data = _json_body(request) or {}
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    ok, err = reabrir_conversa(cid)
    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Não reabriu."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_pairing(request):
    data = _json_body(request) or {}
    _p, err = pedir_codigo_pareamento(str(data.get("telefone") or ""))
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_trocar(request):
    _p, err = pedir_trocar_whatsapp()
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True})


def _ctype_pelos_bytes(raw: bytes, ctype: str) -> str:
    if raw.startswith(b"OggS"):
        return "audio/ogg"
    if raw.startswith(b"ID3") or (len(raw) > 2 and raw[0] == 0xFF and (raw[1] & 0xE0) == 0xE0):
        return "audio/mpeg"
    if raw.startswith(b"\x1aE\xdf\xa3"):
        return "video/webm" if ctype.startswith("video") else "audio/webm"
    if raw.startswith(b"RIFF") and raw[8:12] == b"WAVE":
        return "audio/wav"
    if raw.startswith(b"%PDF"):
        return "application/pdf"
    if raw.startswith(b"\x89PNG"):
        return "image/png"
    if raw.startswith(b"\xff\xd8"):
        return "image/jpeg"
    if raw.startswith(b"RIFF") and raw[8:12] == b"WEBP":
        return "image/webp"
    return ctype


def _arquivo_midia_response(m) -> FileResponse:
    if not m.arquivo:
        raise Http404("Mídia não encontrada.")
    try:
        if not m.arquivo.storage.exists(m.arquivo.name):
            raise Http404("Mídia não encontrada.")
    except Http404:
        raise
    except Exception as exc:
        raise Http404("Mídia não encontrada.") from exc
    ctype = "application/octet-stream"
    name = (m.arquivo.name or "").lower()
    tipo_m = getattr(m, "tipo_midia", "") or ""
    if tipo_m in ("image", "sticker") or name.endswith((".jpg", ".jpeg", ".png", ".webp")):
        ctype = "image/jpeg"
        if name.endswith(".png"):
            ctype = "image/png"
        elif name.endswith(".webp"):
            ctype = "image/webp"
    elif tipo_m == "video" or name.endswith((".mp4", ".webm", ".mov")):
        ctype = "video/mp4"
        if name.endswith(".webm"):
            ctype = "video/webm"
    elif tipo_m == "audio" or name.endswith((".ogg", ".opus", ".mp3", ".m4a", ".webm")):
        ctype = "audio/ogg"
        if name.endswith(".mp3"):
            ctype = "audio/mpeg"
        elif name.endswith(".webm"):
            ctype = "audio/webm"
    elif name.endswith(".pdf"):
        ctype = "application/pdf"
    fh = m.arquivo.open("rb")
    try:
        head = fh.read(16)
        ctype = _ctype_pelos_bytes(head, ctype)
        fh.seek(0)
    except Exception:
        try:
            fh.seek(0)
        except Exception:
            fh.close()
            raise
    resp = FileResponse(fh, content_type=ctype)
    if ctype == "application/pdf" or str(ctype).startswith("video/"):
        resp["Content-Disposition"] = "inline"
    return resp


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_midia(request, pk: int):
    try:
        m = WhatsAppMensagemAgro.objects.get(pk=int(pk))
    except (WhatsAppMensagemAgro.DoesNotExist, TypeError, ValueError) as exc:
        raise Http404("Mídia não encontrada.") from exc
    return _arquivo_midia_response(m)


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_foto(request, pk: int):
    try:
        c = WhatsAppConversaAgro.objects.get(pk=int(pk))
    except (WhatsAppConversaAgro.DoesNotExist, TypeError, ValueError) as exc:
        raise Http404("Foto não encontrada.") from exc
    if not c.foto_perfil:
        raise Http404("Foto não encontrada.")
    name = (c.foto_perfil.name or "").lower()
    ctype = "image/jpeg"
    if name.endswith(".png"):
        ctype = "image/png"
    elif name.endswith(".webp"):
        ctype = "image/webp"
    return FileResponse(c.foto_perfil.open("rb"), content_type=ctype)


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_foto(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    ok, err = gravar_foto_perfil(
        jid=str(data.get("jid") or ""),
        telefone=str(data.get("telefone") or ""),
        jid_lid=str(data.get("jid_lid") or data.get("lid") or ""),
        midia_b64=str(data.get("midia_b64") or ""),
        mime=str(data.get("mime") or ""),
        forcar=bool(data.get("forcar")),
    )
    if not ok and err not in ("ignorado",):
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True, "info": err or ""})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_estado(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    atualizar_ponte(
        status=str(data.get("status") or ""),
        qr=str(data.get("qr") or ""),
        numero=str(data.get("numero") or ""),
        aviso=str(data.get("aviso") or ""),
        pairing_code=str(data.get("pairing_code") or ""),
    )
    lids = data.get("lids")
    if isinstance(lids, dict) and lids:
        aplicar_mapa_lid(lids)
    return JsonResponse({"ok": True})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_lids(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    n = aplicar_mapa_lid(data.get("lids") or {})
    return JsonResponse({"ok": True, "n": n})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_status(request):
    return JsonResponse({"ok": True, "autores": listar_status()})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_status_midia(request, pk: int):
    try:
        s = WhatsAppStatusAgro.objects.get(pk=int(pk))
    except (WhatsAppStatusAgro.DoesNotExist, TypeError, ValueError) as exc:
        raise Http404("Mídia não encontrada.") from exc
    return _arquivo_midia_response(s)


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_status(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    _s, err = processar_status(
        jid=str(data.get("jid") or ""),
        texto=str(data.get("texto") or ""),
        nome=str(data.get("nome") or ""),
        wa_id=str(data.get("wa_id") or ""),
        ts=data.get("ts"),
        tipo_midia=str(data.get("tipo_midia") or ""),
        midia_b64=str(data.get("midia_b64") or ""),
        mime=str(data.get("mime") or ""),
        nome_arquivo=str(data.get("nome_arquivo") or ""),
        telefone=str(data.get("telefone") or ""),
        jid_lid=str(data.get("jid_lid") or data.get("lid") or ""),
    )
    if err in ("ignorado", "duplicada"):
        return JsonResponse({"ok": True, err: True})
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True})


def _entrada_no_fundo(kwargs: dict, lids) -> None:
    close_old_connections()
    try:
        with _entrada_fila:
            pacote = dict(kwargs or {})
            url_midia = str(pacote.pop("midia_url", "") or "")
            if url_midia and not pacote.get("midia_b64") and pacote.get("tipo_midia") == "audio":
                from produtos.wa_fila_spool import baixar_audio

                b64, mime = baixar_audio(url_midia)
                if b64:
                    pacote["midia_b64"] = b64
                    if mime:
                        pacote["mime"] = mime
            processar_entrada(**pacote)
            if isinstance(lids, dict) and lids:
                aplicar_mapa_lid(lids)
    except Exception:
        logger.exception("entrada whatsapp")
    finally:
        close_old_connections()


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_evolution(request):
    """Webhook da Evolution. A sessão já está aberta; isto só grava no painel."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    if not evo_ativo():
        return JsonResponse({"ok": False, "erro": "evolution desligada"}, status=503)
    data = _json_body(request) or {}
    itens = entradas_de_evolution(data)
    for kwargs in itens:
        threading.Thread(
            target=_entrada_no_fundo,
            args=(kwargs, None),
            daemon=True,
        ).start()
    return JsonResponse({"ok": True, "n": len(itens)})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_zapi(request):
    """Webhook da Z-API Omni. Não abre QR e não chama a Evolution."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    if not zapi_ativo():
        return JsonResponse({"ok": False, "erro": "z-api desligada"}, status=503)
    data = _json_body(request) or {}
    from produtos.models import WhatsAppMensagemAgro

    for st in status_de_zapi(data):
        if st.get("erro"):
            WhatsAppMensagemAgro.objects.filter(wa_id=st["wa_id"]).update(
                erro_envio=st["erro"][:180],
                ack=0,
            )
        elif st.get("ack"):
            aplicar_ack_wa(wa_id=st["wa_id"], ack=int(st["ack"]))
    n_reacao = receber_reacoes_zapi(data)
    itens = entradas_de_zapi(data)
    for kwargs in itens:
        threading.Thread(
            target=_entrada_no_fundo,
            args=(kwargs, None),
            daemon=True,
        ).start()
    return JsonResponse({"ok": True, "n": len(itens) + n_reacao})


def _drenar_fila(limite: int = 20) -> int:
    from produtos.atendimento_whatsapp_util import (
        aplicar_ack_wa,
        receber_reacoes_zapi,
        status_de_zapi,
    )
    from produtos.models import WhatsAppMensagemAgro
    from produtos.wa_fila_spool import apagar, listar

    n = 0
    for pacote in listar(limite):
        try:
            corpo = pacote.get("corpo") if isinstance(pacote.get("corpo"), dict) else {}
            for st in status_de_zapi(corpo):
                if st.get("erro"):
                    WhatsAppMensagemAgro.objects.filter(wa_id=st["wa_id"]).update(
                        erro_envio=st["erro"][:180],
                        ack=0,
                    )
                elif st.get("ack"):
                    aplicar_ack_wa(wa_id=st["wa_id"], ack=int(st["ack"]))
            receber_reacoes_zapi(corpo)
            itens = entradas_de_zapi(corpo)
            b64 = str(pacote.get("audio_b64") or "")
            mime = str(pacote.get("audio_mime") or "")
            for kwargs in itens:
                kwargs.pop("midia_url", None)
                if b64 and kwargs.get("tipo_midia") == "audio" and not kwargs.get("midia_b64"):
                    kwargs["midia_b64"] = b64
                    if mime:
                        kwargs["mime"] = mime
                processar_entrada(**kwargs)
            apagar(str(pacote.get("id") or ""))
            n += 1
        except Exception:
            logger.exception("fila zap")
            break
    return n


@login_required_zap_api
@require_POST
def api_atendimento_whatsapp_fila_puxar(request):
    """A tela puxa o que o receptor guardou enquanto o Django estava fora."""
    return JsonResponse({"ok": True, "n": _drenar_fila()})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_resumo_lojas(request):
    from produtos.atendimento_whatsapp_resumo import resumo_lojas

    codigo = (request.GET.get("periodo") or "hoje").strip()
    if codigo not in ("hoje", "7", "30"):
        codigo = "hoje"
    return JsonResponse({"ok": True, **resumo_lojas(codigo)})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_entrada(request):
    """Grava a mensagem do celular sem segurar o clique na conversa."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    kwargs = {
        "jid": str(data.get("jid") or ""),
        "texto": str(data.get("texto") or ""),
        "nome": str(data.get("nome") or ""),
        "wa_id": str(data.get("wa_id") or ""),
        "historico": bool(data.get("historico")),
        "de_mim": bool(data.get("de_mim")),
        "ts": data.get("ts"),
        "tipo_midia": str(data.get("tipo_midia") or ""),
        "midia_b64": str(data.get("midia_b64") or ""),
        "mime": str(data.get("mime") or ""),
        "nome_arquivo": str(data.get("nome_arquivo") or ""),
        "telefone": str(data.get("telefone") or ""),
        "jid_lid": str(data.get("jid_lid") or data.get("lid") or ""),
        "nome_loja": str(data.get("nome_loja") or ""),
        "reply_wa_id": str(data.get("reply_wa_id") or "")[:80],
        "reply_texto": str(data.get("reply_texto") or "")[:200],
        "reply_de_status": bool(data.get("reply_de_status")),
        "reply_midia_b64": str(data.get("reply_midia_b64") or ""),
        "reply_mime": str(data.get("reply_mime") or ""),
        "reply_tipo_midia": str(data.get("reply_tipo_midia") or "")[:16],
        "buraco": bool(data.get("buraco")),
        "buraco_desde": data.get("buraco_desde") or 0,
    }
    lids = data.get("lids") if isinstance(data.get("lids"), dict) else None
    threading.Thread(
        target=_entrada_no_fundo,
        args=(kwargs, lids),
        daemon=True,
    ).start()
    return JsonResponse({"ok": True})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_arquivo(request):
    """Ponte: celular ou WhatsApp Web arquivou / desarquivou o chat."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    raw = data.get("arquivada")
    if raw is None:
        raw = data.get("archived")
    if isinstance(raw, str):
        arquivada = raw.strip().lower() in ("1", "true", "sim", "yes")
    else:
        arquivada = bool(raw)
    ok, info = aplicar_arquivo_zap(
        jid=str(data.get("jid") or ""),
        telefone=str(data.get("telefone") or ""),
        jid_lid=str(data.get("jid_lid") or data.get("lid") or ""),
        arquivada=arquivada,
        operador=str(data.get("operador") or "WhatsApp")[:120],
    )
    if not ok and info == "conversa_nao_encontrada":
        return JsonResponse({"ok": True, "info": info})
    if not ok:
        return JsonResponse({"ok": False, "erro": info or "falhou"}, status=400)
    return JsonResponse({"ok": True, "info": info or ""})


@csrf_exempt
@require_GET
def api_atendimento_whatsapp_bridge_midia(request, pk: int):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    try:
        m = WhatsAppMensagemAgro.objects.get(pk=int(pk))
    except (WhatsAppMensagemAgro.DoesNotExist, TypeError, ValueError) as exc:
        raise Http404("Mídia não encontrada.") from exc
    return _arquivo_midia_response(m)


@csrf_exempt
@require_GET
def api_atendimento_whatsapp_bridge_saida(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    toque_heartbeat()
    from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve

    cfg = carregar_bot_leve()
    try:
        poll_seg = max(8, min(30, int(cfg.get("poll_saida_seg") or 10)))
    except (TypeError, ValueError):
        poll_seg = 10
    sync_hora = str(cfg.get("sync_agenda_fotos_hora") or "00:00").strip()[:5] or "00:00"
    # A lista não pede foto. Uma por vez, só depois de mensagem e se ainda não há arquivo.
    fotos = listar_fotos_pendentes(limit=1)
    return JsonResponse(
        {
            "ok": True,
            "saida": listar_saida_pendente(),
            "pedidos": listar_pedidos_pendentes(),
            "fotos": fotos,
            "poll_seg": poll_seg,
            "sync_agenda_fotos_hora": sync_hora,
        }
    )


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_saida_ok(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    ids_raw = data.get("ids") or []
    ids = []
    if isinstance(ids_raw, list):
        for x in ids_raw:
            try:
                ids.append(int(x))
            except (TypeError, ValueError):
                continue
    n = marcar_enviadas(ids, erro=str(data.get("erro") or ""), wa_id=str(data.get("wa_id") or ""))
    return JsonResponse({"ok": True, "n": n})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_contatos(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    try:
        pid = int(data.get("pedido_id") or 0)
    except (TypeError, ValueError):
        pid = 0
    n = gravar_agenda_zap(data.get("itens") or [], pedido_id=pid)
    return JsonResponse({"ok": True, "n": n})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_reacao(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    from_me = bool(data.get("de_mim") or data.get("from_me"))
    m = aplicar_reacao_wa(
        target_wa_id=str(data.get("target_wa_id") or data.get("wa_id") or ""),
        emoji=str(data.get("emoji") or ""),
        from_me=from_me,
        jid=str(data.get("jid") or ""),
        telefone=str(data.get("telefone") or ""),
        jid_lid=str(data.get("jid_lid") or ""),
    )
    alvo_jid = str(data.get("target_jid") or data.get("chat_jid") or data.get("remote_jid") or "")
    de_grupo = bool(data.get("de_grupo")) or "@g.us" in alvo_jid.lower()
    if m is None and data.get("de_status") and not from_me and not de_grupo:
        from produtos.atendimento_whatsapp_util import gravar_reacao_de_status

        m = gravar_reacao_de_status(
            jid=str(data.get("jid") or ""),
            telefone=str(data.get("telefone") or ""),
            jid_lid=str(data.get("jid_lid") or ""),
            nome=str(data.get("nome") or ""),
            emoji=str(data.get("emoji") or ""),
            status_wa_id=str(data.get("target_wa_id") or data.get("wa_id") or ""),
            evento_wa_id=str(data.get("evento_wa_id") or ""),
            ts=data.get("ts"),
            reply_midia_b64=str(data.get("reply_midia_b64") or ""),
            reply_mime=str(data.get("reply_mime") or ""),
            reply_tipo_midia=str(data.get("reply_tipo_midia") or ""),
        )
    return JsonResponse({"ok": True, "achou": m is not None})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_ack(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    try:
        ack = int(data.get("ack") or 0)
    except (TypeError, ValueError):
        ack = 0
    ok = aplicar_ack_wa(wa_id=str(data.get("wa_id") or ""), ack=ack)
    return JsonResponse({"ok": True, "achou": ok})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_presenca(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    ok = marcar_digitando(
        jid=str(data.get("jid") or ""),
        telefone=str(data.get("telefone") or ""),
        jid_lid=str(data.get("jid_lid") or ""),
        ativo=bool(data.get("digitando") if "digitando" in data else data.get("composing", True)),
    )
    return JsonResponse({"ok": True, "achou": ok})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_pedido_ok(request):
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    try:
        pid = int(data.get("pedido_id") or 0)
    except (TypeError, ValueError):
        pid = 0
    erro = str(data.get("erro") or "")
    marcar_pedido(pid, ok=not bool(erro), erro=erro)
    return JsonResponse({"ok": True})


def _orcamento_zap_loja(data: dict, autor: str) -> tuple[bool, str, int]:
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.atendimento_whatsapp_recursos import recurso_on

    cfg = carregar_bot()
    if not recurso_on(cfg, "feat_orcamento_zap"):
        return False, "Ligue «Orçamento no Zap» em Bot → Recursos.", 0
    texto = str(data.get("texto") or "").strip()
    if not texto:
        return False, "Texto do orçamento vazio.", 0
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    if cid <= 0:
        conv, err_ab = abrir_conversa_busca(
            telefone=str(data.get("telefone") or ""),
            nome=str(data.get("nome") or ""),
            jid=str(data.get("jid") or ""),
        )
        if err_ab or conv is None:
            return False, err_ab or "Não achou o chat.", 0
        cid = int(conv.pk)
    m, err = enviar_loja(conversa_id=cid, texto=texto, autor=autor or "Loja")
    if m is None or err:
        return False, err or "Não enviou.", 0
    return True, "", cid


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_registrar_origin_publica(request):
    """PC da loja (túnel) grava a URL HTTPS atual no PDV — botão Z / SistApp passam a apontar para cá."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    origin = (data.get("origin") or data.get("url") or "").strip()
    from produtos.agro_wa_public_origin_store import registrar_origin_publica

    ok, msg = registrar_origin_publica(origin, fonte="pc")
    if not ok:
        return JsonResponse({"ok": False, "erro": msg}, status=400)
    return JsonResponse({"ok": True, "origin": msg})


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_bridge_orcamento(request):
    """O PDV da Sistvale manda o orçamento para cá."""
    if not token_ponte_ok(request):
        return _bridge_forbidden()
    data = _json_body(request) or {}
    ok, err, cid = _orcamento_zap_loja(data, str(data.get("autor") or "Loja"))
    if not ok:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({"ok": True, "conversa_id": cid})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_recursos(request):
    """Flags públicas pro PDV/chat (tudo off até Renan ligar no Bot)."""
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.atendimento_whatsapp_recursos import catalogo_para_api, flags_recursos, relatorio_dia, recurso_on

    cfg = carregar_bot()
    out = {
        "ok": True,
        "recursos": flags_recursos(cfg),
        "catalogo": catalogo_para_api(cfg),
        "respostas_prontas": str(cfg.get("respostas_prontas") or ""),
    }
    if recurso_on(cfg, "feat_relatorio_dia"):
        out["relatorio_dia"] = relatorio_dia()
    return JsonResponse(out)


@login_required_zap_api
@require_POST
@ensure_csrf_cookie
def api_atendimento_whatsapp_recurso_acao(request):
    """Ações dos recursos — recusam se a flag estiver off."""
    from produtos.atendimento_whatsapp_util import modo_ensaio_whatsapp, sincronizar_operador_ensaio
    from produtos.atendimento_whatsapp_recursos import (
        acao_enviar_chave_pix,
        acao_comprovante_venda,
        acao_entrega_status,
        acao_lembrete_fiado,
        acao_lista_espera_avisar,
        acao_marcar_espera,
        acao_set_vip,
        recurso_on,
    )
    from produtos.atendimento_whatsapp_bot_config import carregar_bot

    data = _json_body(request) or {}
    if modo_ensaio_whatsapp(request):
        sincronizar_operador_ensaio(request)
    acao = str(data.get("acao") or "").strip().lower()
    autor = _autor_wa(request, data)
    cfg = carregar_bot()
    try:
        cid = int(data.get("conversa_id") or 0)
    except (TypeError, ValueError):
        cid = 0

    def _cid_pelo_telefone() -> tuple[int, str]:
        if cid > 0:
            return cid, ""
        conv, err_ab = abrir_conversa_busca(
            telefone=str(data.get("telefone") or ""),
            nome=str(data.get("nome") or ""),
            jid=str(data.get("jid") or ""),
        )
        if err_ab or conv is None:
            return 0, err_ab or "Não achou o chat."
        return int(conv.pk), ""

    if acao == "pix":
        if cid <= 0:
            return JsonResponse({"ok": False, "erro": "Abra um chat antes de enviar a chave Pix."}, status=400)
        ok, err = acao_enviar_chave_pix(conversa_id=cid, autor=autor)
    elif acao == "comprovante":
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse({"ok": False, "erro": err_ab}, status=400)
        ok, err = acao_comprovante_venda(
            conversa_id=cid,
            venda=str(data.get("venda") or ""),
            total=str(data.get("total") or ""),
            nome=str(data.get("nome") or ""),
            autor=autor,
        )
    elif acao == "entrega":
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse({"ok": False, "erro": err_ab}, status=400)
        ok, err = acao_entrega_status(
            conversa_id=cid,
            status=str(data.get("status") or ""),
            nome=str(data.get("nome") or ""),
            autor=autor,
        )
    elif acao == "lembrete_fiado":
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse({"ok": False, "erro": err_ab}, status=400)
        ok, err = acao_lembrete_fiado(conversa_id=cid, autor=autor)
    elif acao == "espera_marcar":
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse({"ok": False, "erro": err_ab}, status=400)
        ok, err = acao_marcar_espera(conversa_id=cid, produto=str(data.get("produto") or ""))
    elif acao == "espera_avisar":
        ok, err = acao_lista_espera_avisar(
            conversa_id=cid, produto=str(data.get("produto") or ""), autor=autor
        )
    elif acao == "vip":
        tags = data.get("tags") if isinstance(data.get("tags"), list) else None
        ok, err = acao_set_vip(conversa_id=cid, vip=bool(data.get("vip")), tags=tags)
    elif acao == "orcamento":
        if not recurso_on(cfg, "feat_orcamento_zap"):
            return JsonResponse(
                {"ok": False, "erro": "Ligue «Orçamento no Zap» em Bot → Recursos."},
                status=400,
            )
        texto = str(data.get("texto") or "").strip()
        if not texto:
            return JsonResponse({"ok": False, "erro": "Texto do orçamento vazio."}, status=400)
        if cid <= 0:
            conv, err_ab = abrir_conversa_busca(
                telefone=str(data.get("telefone") or ""),
                nome=str(data.get("nome") or ""),
                jid=str(data.get("jid") or ""),
            )
            if err_ab or conv is None:
                return JsonResponse({"ok": False, "erro": err_ab or "Não achou o chat."}, status=400)
            cid = int(conv.pk)
        m, err = enviar_loja(conversa_id=cid, texto=texto, autor=autor)
        ok, err = (m is not None and not err), (err or "")
        if ok:
            return JsonResponse({"ok": True, "conversa_id": cid})
    elif acao == "pedir_loja_aviso":
        if not recurso_on(cfg, "feat_pedir_loja_aviso"):
            return JsonResponse({"ok": False, "erro": "Recurso desligado (Bot → Recursos)."}, status=400)
        texto = str(data.get("texto") or "Atualização do pedido entre lojas.").strip()
        destino = str(data.get("loja") or "").strip().lower()
        if cid <= 0 and not str(data.get("telefone") or "").strip():
            tel_cfg = cfg.get("zap_tel_vila") if "vila" in destino else cfg.get("zap_tel_centro")
            data = dict(data)
            data["telefone"] = tel_cfg or ""
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse(
                {"ok": False, "erro": err_ab or "Cadastre o Zap da loja em Ajustes → Lojas."},
                status=400,
            )
        m, err = enviar_loja(conversa_id=cid, texto=texto, autor=autor or "Sistema")
        ok, err = (m is not None and not err), (err or "")
    elif acao == "fornecedor":
        if not recurso_on(cfg, "feat_fornecedor_zap"):
            return JsonResponse({"ok": False, "erro": "Recurso desligado (Bot → Recursos)."}, status=400)
        texto = str(data.get("texto") or "").strip()
        if not texto:
            return JsonResponse({"ok": False, "erro": "Texto da folha vazio."}, status=400)
        cid, err_ab = _cid_pelo_telefone()
        if err_ab:
            return JsonResponse({"ok": False, "erro": err_ab}, status=400)
        m, err = enviar_loja(conversa_id=cid, texto=texto, autor=autor or "Compras")
        ok, err = (m is not None and not err), (err or "")
    elif acao == "audio_texto":
        if not recurso_on(cfg, "feat_audio_texto"):
            return JsonResponse({"ok": False, "erro": "Recurso desligado (Bot → Recursos)."}, status=400)
        from produtos.atendimento_whatsapp_audio_texto import agendar_transcricao

        try:
            mid = int(data.get("mensagem_id") or 0)
        except (TypeError, ValueError):
            mid = 0
        if mid <= 0:
            return JsonResponse({"ok": False, "erro": "Não achei áudio nesta conversa."}, status=400)
        return JsonResponse({"ok": True, "estado": agendar_transcricao(mid)})
    else:
        return JsonResponse({"ok": False, "erro": "Ação desconhecida."}, status=400)

    if not ok:
        return JsonResponse({"ok": False, "erro": err or "Falhou."}, status=400)
    return JsonResponse({"ok": True})


@login_required_zap_api
@require_GET
def api_atendimento_whatsapp_resumo_lojas(request):
    from produtos.atendimento_whatsapp_resumo import resumo_lojas

    codigo = (request.GET.get("periodo") or "hoje").strip()
    if codigo not in ("hoje", "7", "30"):
        codigo = "hoje"
    return JsonResponse({"ok": True, **resumo_lojas(codigo)})


def _ensaio_zap_ativo() -> bool:
    return os.environ.get("AGRO_WA_TESTE") == "1"


@csrf_exempt
@require_POST
def api_atendimento_whatsapp_ensaio_aviso_venda(request):
    """Gancho de ensaio: recebe aviso de venda simulado e casa ou grava fora.

    Só responde com AGRO_WA_TESTE=1. Loja no ar não usa este caminho.
    """
    if not _ensaio_zap_ativo():
        return JsonResponse({"ok": False, "erro": "Só no ensaio."}, status=404)
    data = _json_body(request) or {}
    from produtos.atendimento_whatsapp_conversao import processar_aviso_venda

    out = processar_aviso_venda(
        telefone=str(data.get("telefone") or data.get("whatsapp") or ""),
        venda_id=str(data.get("venda_id") or data.get("venda") or ""),
        total=str(data.get("total") or ""),
        nome=str(data.get("nome") or ""),
        empresa=str(data.get("empresa") or ""),
        fonte=str(data.get("fonte") or "ensaio_simulado"),
        payload=data if isinstance(data, dict) else {},
    )
    return JsonResponse(out)


@csrf_exempt
@require_GET
def api_atendimento_whatsapp_ensaio_conversoes(request):
    """Lista JSON dos registros (sem tela de %). Só no ensaio."""
    if not _ensaio_zap_ativo():
        return JsonResponse({"ok": False, "erro": "Só no ensaio."}, status=404)
    from produtos.atendimento_whatsapp_conversao import listar_registros_conversao

    try:
        lim = int(request.GET.get("limite") or 50)
    except (TypeError, ValueError):
        lim = 50
    return JsonResponse({"ok": True, "itens": listar_registros_conversao(limite=lim)})
