"""Proteção do checkout, cobertura de entregas e métricas do catálogo."""
import ipaddress
import json
import re
from datetime import timedelta
from hashlib import sha256
from uuid import uuid4

from django.conf import settings
from django.core import signing
from django.core.cache import cache
from django.core.exceptions import RequestDataTooBig
from django.db import transaction
from django.db.models import Count, F, Q, Sum
from django.utils import timezone
from django.utils.crypto import salted_hmac

from produtos.catalogo_delivery_util import ErroPedidoCatalogo, criar_pedido_catalogo_delivery
from produtos.models import CatalogoEnvioPedido, CatalogoLimiteRequisicao, CatalogoVisitaDia

COOKIE_VISITANTE = "catalogo_visitante"
IDADE_VISITANTE = 90 * 86400
EVENTOS = {"visita": None, "produto": "visualizacoes", "adicao": "adicoes", "checkout": "iniciados"}


def ler_json_catalogo(request, limite):
    if request.content_type != "application/json":
        raise ErroPedidoCatalogo("Formato de envio inválido.", 415)
    try:
        if int(request.META.get("CONTENT_LENGTH") or 0) > limite:
            raise ErroPedidoCatalogo("Envio muito grande.", 413)
        raw = request.read(limite + 1)
        if len(raw) > limite:
            raise ErroPedidoCatalogo("Envio muito grande.", 413)
        dados = json.loads(raw.decode("utf-8"))
    except RequestDataTooBig:
        raise ErroPedidoCatalogo("Envio muito grande.", 413) from None
    except (ValueError, RecursionError):
        raise ErroPedidoCatalogo("Dados inválidos.") from None
    if not isinstance(dados, dict):
        raise ErroPedidoCatalogo("Dados inválidos.")
    return dados


def _ip_catalogo(request):
    ip = request.META.get("REMOTE_ADDR", "")
    # Configure apenas atrás de um proxy que acrescente o endereço observado ao final da lista.
    saltos = settings.AGRO_CATALOGO_PROXY_SALTOS
    if saltos:
        encaminhados = request.META.get("HTTP_X_FORWARDED_FOR", "").split(",")
        if len(encaminhados) >= saltos:
            ip = encaminhados[-saltos].strip()
    try:
        endereco = ipaddress.ip_address(ip)
    except ValueError:
        return "desconhecido"
    if endereco.version == 6:
        if endereco.ipv4_mapped:
            return str(endereco.ipv4_mapped)
        return str(ipaddress.ip_network(f"{endereco}/64", strict=False))
    return str(endereco)


def limitar_catalogo(request, operacao, *, por_ip, por_navegador):
    agora = int(timezone.now().timestamp())
    janela = agora // 60
    dimensoes = [("ip", _ip_catalogo(request), por_ip)]
    navegador = visitante_catalogo(request) or request.META.get("CSRF_COOKIE")
    if navegador:
        dimensoes.insert(0, ("navegador", navegador, por_navegador))
    for tipo, valor, maximo in dimensoes:
        chave = salted_hmac("catalogo-limite", f"{operacao}:{tipo}:{valor}", algorithm="sha256").hexdigest()
        with transaction.atomic():
            registro, _ = CatalogoLimiteRequisicao.objects.select_for_update().get_or_create(
                chave=chave, defaults={"janela": janela},
            )
            if registro.janela < janela:
                registro.janela = janela
                registro.quantidade = 0
            if registro.quantidade >= maximo:
                raise ErroPedidoCatalogo("Muitas tentativas. Aguarde um minuto e tente novamente.", 429)
            registro.quantidade += 1
            registro.save(update_fields=["janela", "quantidade"])
    if cache.add("catalogo:limites:limpeza", True, timeout=3600):
        CatalogoLimiteRequisicao.objects.filter(janela__lt=janela - 1440).delete()


def _pedido_registrado(registro, conteudo):
    if registro.conteudo != conteudo:
        raise ErroPedidoCatalogo("Este envio já foi usado para outro pedido. Confira a confirmação anterior.", 409)
    if registro.pedido_id is None:
        raise ErroPedidoCatalogo("O pedido deste envio já foi removido.", 410)
    return registro.pedido


def receber_pedido_catalogo(request, cfg):
    dados = ler_json_catalogo(request, 32 * 1024)
    cabecalho = request.headers.get("Idempotency-Key", "")
    chave = dados.pop("idempotency_key", cabecalho)
    if (
        not isinstance(chave, str)
        or not re.fullmatch(r"[A-Za-z0-9-]{20,96}", chave)
        or (cabecalho and cabecalho != chave)
    ):
        raise ErroPedidoCatalogo("Atualize a página antes de enviar o pedido.")
    chave_hash = sha256(chave.encode()).hexdigest()
    conteudo = salted_hmac(
        "catalogo-pedido", json.dumps(dados, sort_keys=True, separators=(",", ":")), algorithm="sha256",
    ).hexdigest()
    registro = CatalogoEnvioPedido.objects.filter(pk=chave_hash).first()
    if registro:
        return _pedido_registrado(registro, conteudo)
    limitar_catalogo(request, "pedido", por_ip=120, por_navegador=10)
    with transaction.atomic():
        registro, novo = CatalogoEnvioPedido.objects.get_or_create(
            chave=chave_hash, defaults={"conteudo": conteudo},
        )
        if not novo:
            return _pedido_registrado(registro, conteudo)
        pedido = criar_pedido_catalogo_delivery(
            dados, cobertura=cfg.cobertura_entrega, fretes_bairro=cfg.fretes_bairro,
        )
        registro.pedido = pedido
        registro.save(update_fields=["pedido"])
        return pedido


def visitante_catalogo(request):
    try:
        return request.get_signed_cookie(COOKIE_VISITANTE, default="", max_age=IDADE_VISITANTE)
    except signing.BadSignature:
        return ""


def identificar_visitante(request, resposta):
    if not visitante_catalogo(request):
        resposta.set_signed_cookie(
            COOKIE_VISITANTE, uuid4().hex, max_age=IDADE_VISITANTE, httponly=True,
            secure=request.is_secure() or settings.CSRF_COOKIE_SECURE, samesite="Lax",
        )


def registrar_evento_catalogo(visitante, evento):
    dia = timezone.localdate()
    linha, _ = CatalogoVisitaDia.objects.get_or_create(dia=dia, visitante=visitante)
    campo = EVENTOS[evento]
    if campo:
        CatalogoVisitaDia.objects.filter(pk=linha.pk, **{f"{campo}__lt": 500}).update(**{campo: F(campo) + 1})
    if cache.add("catalogo:visitas:limpeza", True, timeout=3600):
        CatalogoVisitaDia.objects.filter(dia__lt=dia - timedelta(days=89)).delete()


def indicadores_catalogo(dias):
    dados = CatalogoVisitaDia.objects.filter(dia__gte=timezone.localdate() - timedelta(days=dias - 1)).aggregate(
        visitantes=Count("visitante", distinct=True),
        visualizacoes=Sum("visualizacoes", default=0),
        adicoes=Sum("adicoes", default=0),
        pedidos_iniciados=Sum("iniciados", default=0),
        visitantes_checkout=Count("visitante", distinct=True, filter=Q(iniciados__gt=0)),
    )
    dados["taxa_checkout"] = (
        100 * dados["visitantes_checkout"] / dados["visitantes"] if dados["visitantes"] else 0
    )
    return dados
