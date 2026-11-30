"""App celular — fotos de produto (hub /vendas/lojas/fotos/)."""

from __future__ import annotations

import json
import logging

from django.http import HttpResponse, JsonResponse
from django.shortcuts import redirect, render
from django.urls import reverse
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_http_methods, require_POST

from produtos.catalogo_agro import obter_produto_model
from produtos.catalogo_delivery_util import delivery_de_extras
from produtos.fotos_produto_pin_util import (
    exigir_operador_api,
    exigir_operador_html,
    gravar_operador_sessao,
    limpar_operador_sessao,
    operador_da_sessao,
)
from produtos.fotos_produto_util import (
    MAX_SLOTS,
    apagar_slot_foto,
    bytes_e_mime_do_slot,
    contagem_fotos,
    delivery_com_extras,
    gravar_slot_foto,
    overlay_get_or_create,
    overlay_por_pid,
    urls_slots_presentes,
    versao_galeria,
)

logger = logging.getLogger(__name__)


def _payload_json(request) -> dict:
    if request.content_type and "application/json" in (request.content_type or ""):
        try:
            return json.loads(request.body.decode("utf-8") or "{}")
        except Exception:
            return {}
    return {k: request.POST.get(k) for k in request.POST.keys()}


def _nome_produto(pid: str, ov) -> str:
    if ov is not None and str(getattr(ov, "nome", "") or "").strip():
        return str(ov.nome).strip()[:200]
    p = obter_produto_model(pid)
    if p is not None and str(getattr(p, "nome", "") or "").strip():
        return str(p.nome).strip()[:200]
    return pid


@require_http_methods(["GET", "POST"])
@ensure_csrf_cookie
def fotos_produto_pin(request):
    from produtos.vendas_lojas_hub_sessao_util import redirect_para_pin

    if operador_da_sessao(request) and request.GET.get("trocar") != "1":
        return redirect("fotos_produto_app")
    return redirect_para_pin(request)


@require_GET
def fotos_produto_logout(request):
    limpar_operador_sessao(request)
    return redirect("vendas_lojas_pin")


@never_cache
@require_GET
@ensure_csrf_cookie
@exigir_operador_html
def fotos_produto_app(request):
    return render(
        request,
        "produtos/fotos_produto/app.html",
        {
            "operador": operador_da_sessao(request),
            "url_api_produto": reverse("api_fotos_produto_detalhe", kwargs={"produto_id": "__ID__"}),
            "url_api_foto": reverse("api_fotos_produto_slot", kwargs={"produto_id": "__ID__"}),
            "url_catalogo_slim": reverse("api_pdv_catalogo_slim"),
            "url_hub": reverse("vendas_lojas_hub"),
            "url_sair": reverse("vendas_lojas_logout"),
            "url_pin": reverse("vendas_lojas_pin"),
        },
    )


def _jpeg_redimensionado(raw: bytes, max_lado: int) -> tuple[bytes, str]:
    """Miniatura JPEG sob demanda (lista do catálogo). Sem Pillow devolve o original."""
    if not raw or max_lado <= 0:
        return raw, "image/jpeg"
    try:
        from io import BytesIO

        from PIL import Image

        im = Image.open(BytesIO(raw))
        if max(im.size) <= max_lado:
            # Já cabe — se for JPEG, devolve; senão reencoda leve.
            if (im.format or "").upper() == "JPEG" and im.mode in ("RGB", "L"):
                return raw, "image/jpeg"
        if im.mode in ("RGBA", "P", "LA"):
            fundo = Image.new("RGB", im.size, (255, 255, 255))
            if im.mode == "P":
                im = im.convert("RGBA")
            if im.mode in ("RGBA", "LA"):
                fundo.paste(im, mask=im.split()[-1])
            else:
                fundo.paste(im)
            im = fundo
        else:
            im = im.convert("RGB")
        im.thumbnail((max_lado, max_lado), Image.Resampling.LANCZOS)
        buf = BytesIO()
        im.save(buf, format="JPEG", quality=72, optimize=True)
        return buf.getvalue(), "image/jpeg"
    except Exception:
        return raw, "image/jpeg"


@require_GET
def produto_foto_bytes(request, produto_id: str):
    """Bytes da foto (slot i=0..3). Público leve — só a imagem, sem dados sensíveis.

    ``w`` opcional (48–1200): miniatura para card do catálogo. Com ``v`` no query,
    permite cache longo no navegador (a versão muda ao trocar a foto).
    """
    pid = str(produto_id or "").strip()[:64]
    try:
        indice = int(request.GET.get("i") or 0)
    except (TypeError, ValueError):
        indice = 0
    if indice < 0 or indice >= MAX_SLOTS:
        return HttpResponse(status=404)
    try:
        w = int(request.GET.get("w") or 0)
    except (TypeError, ValueError):
        w = 0
    if w and (w < 48 or w > 1200):
        w = 0
    v = str(request.GET.get("v") or "").strip()[:16]
    ov = overlay_por_pid(pid)
    if ov is None:
        return HttpResponse(status=404)
    d = delivery_com_extras(delivery_de_extras(ov.cadastro_extras), processar_extras=False)
    raw, mime = bytes_e_mime_do_slot(d, indice)
    if not raw:
        return HttpResponse(status=404)
    if w:
        from django.core.cache import cache

        cache_key = f"agro:foto_w:{pid}:{indice}:{w}:{v or 'x'}"
        cached = cache.get(cache_key) if v else None
        if isinstance(cached, (bytes, bytearray)) and cached:
            raw, mime = bytes(cached), "image/jpeg"
        else:
            raw, mime = _jpeg_redimensionado(raw, w)
            if v and raw:
                try:
                    cache.set(cache_key, raw, timeout=60 * 60 * 24 * 7)
                except Exception:
                    pass
    resp = HttpResponse(raw, content_type=mime or "image/jpeg")
    if v:
        resp["Cache-Control"] = "public, max-age=604800, immutable"
    else:
        resp["Cache-Control"] = "public, max-age=3600"
    return resp


@require_GET
@exigir_operador_api
def api_fotos_produto_detalhe(request, produto_id: str):
    pid = str(produto_id or "").strip()[:64]
    if not pid or pid == "__ID__":
        return JsonResponse({"ok": False, "erro": "Produto inválido."}, status=400)
    ov = overlay_por_pid(pid)
    d = delivery_com_extras(
        delivery_de_extras(getattr(ov, "cadastro_extras", None) if ov else {}),
        processar_extras=False,
    )
    v = versao_galeria(d, getattr(ov, "atualizado_em", None) if ov else None)
    return JsonResponse(
        {
            "ok": True,
            "produto_id": pid,
            "nome": _nome_produto(pid, ov),
            "n_fotos": contagem_fotos(d),
            "slots": urls_slots_presentes(pid, d, v=v),
            "versao": v,
            "operador": operador_da_sessao(request),
        }
    )


@require_http_methods(["POST", "DELETE"])
@exigir_operador_api
def api_fotos_produto_slot(request, produto_id: str):
    pid = str(produto_id or "").strip()[:64]
    if not pid or pid == "__ID__":
        return JsonResponse({"ok": False, "erro": "Produto inválido."}, status=400)
    payload = _payload_json(request)
    try:
        indice = int(payload.get("indice") if payload.get("indice") is not None else request.GET.get("i") or 0)
    except (TypeError, ValueError):
        return JsonResponse({"ok": False, "erro": "Índice inválido."}, status=400)
    if indice < 0 or indice >= MAX_SLOTS:
        return JsonResponse({"ok": False, "erro": "Slot 0 a 3."}, status=400)

    ov = overlay_get_or_create(pid)
    if ov is None:
        return JsonResponse({"ok": False, "erro": "Não foi possível abrir o cadastro."}, status=500)

    if request.method == "DELETE" or str(payload.get("acao") or "").lower() in ("apagar", "delete", "remover"):
        ok, err = apagar_slot_foto(ov, indice=indice)
        if not ok:
            return JsonResponse({"ok": False, "erro": err}, status=400)
    else:
        b64 = str(payload.get("imagem_base64") or payload.get("foto") or "").strip()
        mime = str(payload.get("imagem_mime") or "image/jpeg").strip()[:40]
        ok, err = gravar_slot_foto(ov, indice=indice, imagem_base64=b64, imagem_mime=mime)
        if not ok:
            return JsonResponse({"ok": False, "erro": err}, status=400)

    ov.refresh_from_db()
    d = delivery_com_extras(delivery_de_extras(ov.cadastro_extras), processar_extras=False)
    v = versao_galeria(d, ov.atualizado_em)
    return JsonResponse(
        {
            "ok": True,
            "produto_id": pid,
            "nome": _nome_produto(pid, ov),
            "n_fotos": contagem_fotos(d),
            "slots": urls_slots_presentes(pid, d, v=v),
            "versao": v,
            "operador": getattr(request, "fotos_operador", "") or operador_da_sessao(request),
        }
    )
