"""Fotos em lote no cadastro. A conferência é do operador; aqui não busca foto fora."""

from __future__ import annotations

import json

from django.contrib.auth.decorators import login_required
from django.http import HttpResponse, JsonResponse
from django.views.decorators.http import require_GET, require_POST

from produtos.fotos_lote_util import (
    FotoLoteErro,
    catalogo_postgres_ligado,
    criar_lote,
    desfazer_lote,
    gerar_planilha,
    gravar_lote,
    historico,
    ler_planilha,
    ler_upload,
    ler_zip,
    nome_estavel,
    painel,
)


def _erro(exc: FotoLoteErro) -> JsonResponse:
    return JsonResponse({"ok": False, "erro": exc.mensagem}, status=exc.status)


def _operador_ativo(request):
    user = getattr(request, "user", None)
    if user is None or not user.is_authenticated or not user.is_active:
        return None
    return user


def _json(request) -> dict:
    if not request.body:
        return {}
    try:
        data = json.loads(request.body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise FotoLoteErro("Não entendi o pedido.")
    if not isinstance(data, dict):
        raise FotoLoteErro("Não entendi o pedido.")
    return data


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_painel(request):
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    if not catalogo_postgres_ligado():
        return JsonResponse(
            {
                "ok": False,
                "ligado": False,
                "erro": "Fotos em lote só grava quando o catálogo da loja está no Agro. Aqui está desligado.",
            },
            status=403,
        )
    try:
        return JsonResponse(painel(request.GET.get("categoria") or ""))
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_planilha(request):
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    try:
        blob = gerar_planilha(request.GET.get("categoria") or "")
    except FotoLoteErro as exc:
        return _erro(exc)
    resp = HttpResponse(
        blob,
        content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    resp["Content-Disposition"] = 'attachment; filename="fotos-em-lote.xlsx"'
    return resp


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_receber(request):
    """Recebe pasta, fotos ou ZIP. Não grava na ficha.

    O nome estável é o encaixe de um pacote de fora (fase seguinte, sem implementar).
    """
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    try:
        pares: list[tuple[str, bytes]] = []
        for arq in request.FILES.getlist("fotos"):
            pares.append((nome_estavel(arq.name), ler_upload(arq)))
        mapa = None
        plan = request.FILES.get("planilha")
        if plan is not None:
            mapa = ler_planilha(ler_upload(plan))
        ignorados_extra = 0
        zip_arq = request.FILES.get("zip")
        if zip_arq is not None:
            do_zip = ler_zip(ler_upload(zip_arq))
            ignorados_extra += int(getattr(do_zip, "ignorados", 0) or 0)
            pares.extend(do_zip)
        if not pares:
            raise FotoLoteErro("Mande a pasta, as fotos ou o ZIP.")
        return JsonResponse(
            criar_lote(
                categoria=request.POST.get("categoria") or "",
                pares=pares,
                mapa_planilha=mapa,
                usuario=request.user,
                ignorados_extra=ignorados_extra,
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_gravar(request, lote_id: int):
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    try:
        data = _json(request)
        itens = data.get("itens") if isinstance(data.get("itens"), list) else []
        return JsonResponse(
            gravar_lote(
                lote_id=lote_id,
                chave=str(data.get("chave") or ""),
                escolhas=itens,
                usuario=request.user,
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_historico(request):
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    try:
        return JsonResponse(historico())
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_desfazer(request, lote_id: int):
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    try:
        return JsonResponse(desfazer_lote(lote_id=lote_id, usuario=request.user))
    except FotoLoteErro as exc:
        return _erro(exc)
