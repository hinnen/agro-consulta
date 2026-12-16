"""Fotos em lote no cadastro. A conferência é do operador; aqui não busca foto fora."""

from __future__ import annotations

import json

from django.contrib.auth.decorators import login_required
from django.http import HttpResponse, JsonResponse
from django.views.decorators.http import require_GET, require_POST

from produtos.fotos_lote_util import (
    FotoLoteErro,
    buscar_produtos_catalogo,
    catalogo_postgres_ligado,
    fotos_lote_modo_simplificado,
    criar_lote,
    desfazer_lote,
    escolher_produto,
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


_MSG_FASE_SEGUINTE = "Desligado nesta versão. Próxima etapa do Central de Fotos."


def _exigir_modo_completo() -> None:
    if fotos_lote_modo_simplificado():
        raise FotoLoteErro(_MSG_FASE_SEGUINTE, 403)


def _operador_ativo(request):
    user = getattr(request, "user", None)
    if user is None or not user.is_authenticated or not user.is_active:
        return None
    return user


def _perfil_gestao_por_rotulo(nome: str):
    """Um único PerfilUsuario ativo com o rótulo do PIN (nome na sessão da Gestão)."""
    from base.models import PerfilUsuario
    from produtos.caixa_util import rotulo_usuario_django

    alvo = (nome or "").strip().casefold()
    if not alvo:
        return None
    encontrado = None
    for perfil in PerfilUsuario.objects.filter(ativo=True).select_related("user").iterator(
        chunk_size=400
    ):
        user = perfil.user
        if not getattr(user, "is_active", False):
            continue
        rotulo = (
            rotulo_usuario_django(user) or (perfil.codigo_vendedor or "").strip()
        ).casefold()
        if rotulo != alvo:
            continue
        if encontrado is not None:
            return None
        encontrado = perfil
    return encontrado


def _perfil_operador_gestao(request):
    """Gestão liberada + operador do PIN (id na sessão ou nome, como o resto da Gestão)."""
    from base.models import PerfilUsuario

    if not request.session.get("gestao_pin_liberado"):
        raise FotoLoteErro("Identifique-se na Gestão com o PIN.", 403)

    nome_sess = str(request.session.get("pdv_operador_nome") or "").strip()
    perfil = None
    if nome_sess:
        perfil = _perfil_gestao_por_rotulo(nome_sess)

    uid = 0
    try:
        uid = int(request.session.get("pdv_operador_user_id") or 0)
    except (TypeError, ValueError):
        uid = 0

    if perfil is None and uid > 0:
        perfil = (
            PerfilUsuario.objects.select_related("user", "funcionario")
            .filter(user_id=uid, ativo=True)
            .first()
        )
        if perfil is None or not getattr(perfil.user, "is_active", False):
            perfil = None

    if perfil is None:
        raise FotoLoteErro("Identifique-se na Gestão com o PIN.", 403)

    if uid != int(perfil.user_id):
        request.session["pdv_operador_user_id"] = int(perfil.user_id)
        request.session.modified = True

    return perfil


def _contexto(request) -> dict:
    """Operador da Gestão (PIN + perfil ativo), não só a conta do navegador."""
    user = _operador_ativo(request)
    if user is None:
        raise FotoLoteErro("Entre de novo para usar fotos em lote.", 403)
    perfil = _perfil_operador_gestao(request)
    empresa = None
    func = getattr(perfil, "funcionario", None)
    if func is not None and getattr(func, "empresa_id", None):
        empresa = int(func.empresa_id)
    return {"user": user, "operador_user_id": int(perfil.user_id), "empresa_id": empresa}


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


def _empresa_painel_leitura(request) -> int | None:
    """Empresa do operador da Gestão, se o PIN estiver válido na sessão Django."""
    try:
        return _contexto(request)["empresa_id"]
    except FotoLoteErro:
        return None


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_painel(request):
    if not catalogo_postgres_ligado():
        return JsonResponse(
            {
                "ok": False,
                "ligado": False,
                "erro": "Fotos em lote só grava quando o catálogo da loja está no Agro. Aqui está desligado.",
            },
            status=403,
        )
    if _operador_ativo(request) is None:
        return JsonResponse({"ok": False, "erro": "Entre de novo para usar fotos em lote."}, status=403)
    empresa_id = _empresa_painel_leitura(request)
    return JsonResponse(painel(request.GET.get("categoria") or "", empresa_id=empresa_id))


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_buscar(request):
    """Catálogo ativo (PG) — nome, GM e EAN; não depende do Mongo nem da categoria do lote."""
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
        _contexto(request)
        termo = str(request.GET.get("q") or "").strip()
        if not termo or len(termo) < 2 or (termo.isdigit() and len(termo) < 4):
            return JsonResponse({"ok": True, "produtos": []})
        try:
            lim = int(request.GET.get("limit") or 120)
        except (TypeError, ValueError):
            lim = 120
        return JsonResponse(
            {"ok": True, "produtos": buscar_produtos_catalogo(termo, limit=lim)}
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_planilha(request):
    try:
        _exigir_modo_completo()
        ctx = _contexto(request)
        blob = gerar_planilha(request.GET.get("categoria") or "", empresa_id=ctx["empresa_id"])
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
    try:
        ctx = _contexto(request)
        pares: list[tuple[str, bytes]] = []
        for arq in request.FILES.getlist("fotos"):
            pares.append((nome_estavel(arq.name), ler_upload(arq)))
        mapa = None
        plan = request.FILES.get("planilha")
        if plan is not None:
            _exigir_modo_completo()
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
                operador_user_id=ctx["operador_user_id"],
                empresa_id=ctx["empresa_id"],
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_escolher(request, lote_id: int):
    try:
        ctx = _contexto(request)
        data = _json(request)
        return JsonResponse(
            escolher_produto(
                lote_id=lote_id,
                item_id=int(data.get("item_id") or 0),
                produto_id=str(data.get("produto_id") or ""),
                usuario=request.user,
                operador_user_id=ctx["operador_user_id"],
                empresa_id=ctx["empresa_id"],
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)
    except (TypeError, ValueError):
        return JsonResponse({"ok": False, "erro": "Não entendi o produto."}, status=400)


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_gravar(request, lote_id: int):
    try:
        ctx = _contexto(request)
        data = _json(request)
        itens = data.get("itens") if isinstance(data.get("itens"), list) else []
        return JsonResponse(
            gravar_lote(
                lote_id=lote_id,
                chave=str(data.get("chave") or ""),
                escolhas=itens,
                usuario=request.user,
                operador_user_id=ctx["operador_user_id"],
                empresa_id=ctx["empresa_id"],
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_GET
def api_fotos_lote_historico(request):
    try:
        _exigir_modo_completo()
        ctx = _contexto(request)
        return JsonResponse(
            historico(operador_user_id=ctx["operador_user_id"], empresa_id=ctx["empresa_id"])
        )
    except FotoLoteErro as exc:
        return _erro(exc)


@login_required(login_url="/entrar/")
@require_POST
def api_fotos_lote_desfazer(request, lote_id: int):
    try:
        _exigir_modo_completo()
        ctx = _contexto(request)
        return JsonResponse(
            desfazer_lote(
                lote_id=lote_id,
                usuario=request.user,
                operador_user_id=ctx["operador_user_id"],
                empresa_id=ctx["empresa_id"],
            )
        )
    except FotoLoteErro as exc:
        return _erro(exc)
