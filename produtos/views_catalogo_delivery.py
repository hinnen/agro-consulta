"""Views públicas e gestão do catálogo delivery GM Agro."""
from __future__ import annotations

import base64
import json
import logging
import re
import unicodedata

from django.conf import settings
from django.core import signing
from django.contrib.auth.decorators import login_required, user_passes_test
from django.http import HttpResponse, JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_http_methods, require_POST

from produtos.catalogo_delivery_util import (
    ErroPedidoCatalogo,
    CATALOGO_MAX_NIVEIS,
    PESOS_GRADE_CATALOGO,
    _strip_data_url,
    agrupar_itens_por_categoria,
    arvore_navegacao_catalogo,
    cards_home_catalogo,
    comprimir_imagem_upload,
    excluir_categoria_catalogo,
    listar_categorias_arvore,
    listar_itens_catalogo,
    mais_pedidos_catalogo,
    listar_produtos_delivery_para_vinculo,
    montar_imagem_og_preview,
    obter_config_catalogo,
    opcoes_pai_categoria,
    profundidade_por_parent_id,
    salvar_foto_categoria,
    salvar_cor_categoria,
    normalizar_cor_categoria,
    url_imagem_categoria,
    data_url_imagem_categoria,
    salvar_logo_loja,
    slugify_categoria,
)
from produtos.catalogo_frete import ler_fretes_bairro_campos, linhas_fretes_bairro
from produtos.catalogo_geo_util import (
    CIDADE_CATALOGO,
    GEO_SALT,
    UF_CATALOGO,
    bairro_catalogo,
    conferir_cobertura,
    conferir_municipio,
    interpretar_cobertura,
    localizacao_de_latlng,
)
from produtos.catalogo_ruas import lista_ruas_jacupiranga
from produtos.entrega_bairros_data import BAIRROS_JACUPI_RURAIS, BAIRROS_JACUPI_URBANOS
from produtos.catalogo_operacao import (
    EVENTOS,
    identificar_visitante,
    indicadores_catalogo,
    ler_json_catalogo,
    limitar_catalogo,
    receber_pedido_catalogo,
    registrar_evento_catalogo,
    visitante_catalogo,
)
from produtos.cliente_whatsapp_util import extrair_whatsapp_digits
from produtos.models import CatalogoDeliveryCategoria, CatalogoDeliveryConfig, PedidoEntrega

logger = logging.getLogger(__name__)


def _item_publico(i: dict) -> dict:
    embs = []
    for e in i.get("embalagens") or []:
        embs.append(
            {
                "id": e.get("id"),
                "produto_id": e.get("produto_id"),
                "rotulo": e.get("rotulo") or "",
                "preco": e.get("preco"),
                "nome": e.get("nome") or "",
                "unidade": e.get("unidade") or "",
                "peso_texto": e.get("peso_texto") or "",
                "peso_key": e.get("peso_key") or "",
                "granel": bool(e.get("granel")),
                "por_valor": bool(e.get("por_valor")),
                "ordem": e.get("ordem") or 0,
                "esgotado": bool(e.get("esgotado")),
            }
        )
    return {
        "id": i["id"],
        "nome": i["nome"],
        "ficha": i.get("ficha"),
        "por_kg": bool(i.get("por_kg")),
        "descricao": i.get("descricao") or "",
        "nutricao": i.get("nutricao") or "",
        "preco": i.get("preco"),
        "preco_lista": i.get("preco_lista"),
        "preco_desde": bool(i.get("preco_desde")),
        "marca": i.get("marca") or "",
        "peso_texto": i.get("peso_texto") or "",
        "destaque": bool(i.get("destaque")),
        "esgotado": bool(i.get("esgotado")),
        "imagem": i.get("imagem") or "",
        "imagem_full": i.get("imagem_full") or i.get("imagem") or "",
        "fotos": [u for u in (i.get("fotos") or []) if u],
        "categoria_slug": i.get("categoria_slug") or "",
        "subcategoria_slug": i.get("subcategoria_slug") or "",
        "categoria_nome": i.get("categoria_nome") or "",
        "subcategoria_nome": i.get("subcategoria_nome") or "",
        "subcategoria2_nome": i.get("subcategoria2_nome") or "",
        "subcategoria3_nome": i.get("subcategoria3_nome") or "",
        "subcategoria4_nome": i.get("subcategoria4_nome") or "",
        "path": i.get("path") or "",
        "path_slugs": i.get("path_slugs") or [],
        "peso_keys": i.get("peso_keys") or [],
        "embalagens": embs,
    }


def _staff(u):
    return bool(u and u.is_authenticated and u.is_staff)


def _hex_cor(valor: str, padrao: str) -> str:
    v = (valor or "").strip()
    if len(v) == 7 and v.startswith("#"):
        return v
    return padrao


def _catalogo_og_context(request, cfg) -> dict:
    """Meta Open Graph para preview no WhatsApp (og:image = URL https da logo)."""
    nome = (cfg.nome_loja or "GM Agro").strip() or "GM Agro"
    area = (cfg.area_entrega or "").strip()
    boas = (cfg.mensagem_boas_vindas or "").strip()
    # Título/desc deixam óbvio: delivery de ração (não só «Delivery»)
    og_title = f"Delivery de ração · {nome}"
    partes_desc = ["Catálogo online de rações — peça e receba em casa."]
    if area:
        partes_desc.append(area)
    elif boas:
        partes_desc.append(boas[:120])
    og_description = " ".join(partes_desc)[:220]
    og_url = request.build_absolute_uri("/catalogo/")
    if og_url.startswith("http://") and request.META.get("HTTP_X_FORWARDED_PROTO") == "https":
        og_url = "https://" + og_url[len("http://") :]
    og_image_url = ""
    og_image_type = "image/jpeg"
    if (cfg.logo_base64 or "").strip():
        path = reverse("catalogo_og_image")
        # ?v= muda a URL → força Facebook/WhatsApp a baixar de novo (cache)
        bust = f"card3-{len(cfg.logo_base64)}"
        og_image_url = request.build_absolute_uri(f"{path}?v={bust}")
        if og_image_url.startswith("http://") and request.META.get("HTTP_X_FORWARDED_PROTO") == "https":
            og_image_url = "https://" + og_image_url[len("http://") :]
    return {
        "og_title": og_title,
        "og_description": og_description,
        "og_url": og_url,
        "og_image_url": og_image_url,
        "og_image_type": og_image_type,
        "og_image_width": 1200,
        "og_image_height": 630,
    }


@ensure_csrf_cookie
def catalogo_delivery_view(request):
    cfg = obter_config_catalogo()
    og = _catalogo_og_context(request, cfg)
    if not cfg.publicado and not _staff(request.user):
        return render(
            request,
            "produtos/catalogo/catalogo_indisponivel.html",
            {"config": cfg, **og},
        )
    itens = listar_itens_catalogo(incluir_ocultos_estoque=False)
    home_cats = cards_home_catalogo(itens)
    arvore = arvore_navegacao_catalogo(itens)
    mais, titulo_mais = mais_pedidos_catalogo(itens)
    wa = "".join(c for c in (cfg.whatsapp_contato or "") if c.isdigit())
    resposta = render(
        request,
        "produtos/catalogo/catalogo_delivery.html",
        {
            "config": cfg,
            "itens": itens,
            "mais": mais,
            "titulo_mais": titulo_mais,
            "home_cats": home_cats,
            "enderecos": cfg.enderecos_exibir(),
            "whatsapp_digits": wa,
            "catalogo_bootstrap": [_item_publico(i) for i in mais],
            "arvore_bootstrap": arvore,
            "pesos_grade_bootstrap": PESOS_GRADE_CATALOGO,
            "fretes_bairro": cfg.fretes_bairro,
            "cidade_catalogo": CIDADE_CATALOGO,
            "uf_catalogo": UF_CATALOGO,
            "bairros_urbanos": BAIRROS_JACUPI_URBANOS,
            "bairros_rurais": BAIRROS_JACUPI_RURAIS,
            "ruas_bootstrap": lista_ruas_jacupiranga(),
            "catalogo_vazio": not itens and not home_cats,
            "eh_staff": _staff(request.user),
            **og,
        },
    )
    if request.method == "GET" and not _staff(request.user):
        identificar_visitante(request, resposta)
    return resposta


@require_GET
def api_catalogo_vitrine(request):
    """Página da lista: 24 produtos por vez, filtrados pelo caminho ou pela busca."""
    cfg = obter_config_catalogo()
    if not cfg.publicado and not _staff(request.user):
        resp = JsonResponse({"ok": False, "erro": "Catálogo indisponível."}, status=503)
        resp["Cache-Control"] = "private, no-store"
        return resp
    itens = listar_itens_catalogo(incluir_ocultos_estoque=False)
    q = str(request.GET.get("q") or "").strip()
    path = str(request.GET.get("path") or "").strip().strip("/")
    exato = str(request.GET.get("exato") or "") == "1"
    peso = str(request.GET.get("peso") or "").strip()
    ap = str(request.GET.get("ap") or "").strip()
    try:
        offset = max(0, int(request.GET.get("offset") or 0))
    except (TypeError, ValueError):
        offset = 0
    try:
        limite = int(request.GET.get("limite") or 24)
    except (TypeError, ValueError):
        limite = 24
    limite = max(1, min(limite, 40))

    def _fold(s: str) -> str:
        s = unicodedata.normalize("NFD", (s or "").lower())
        s = "".join(c for c in s if unicodedata.category(c) != "Mn")
        return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", s)).strip()

    q_tokens = _fold(q).split() if q else []

    def _ok(it: dict) -> bool:
        # Filtros baratos primeiro (path/peso/apresentação) antes de montar texto da busca.
        ipath = str(it.get("path") or "")
        if path:
            if exato:
                if ipath != path:
                    return False
            elif ipath != path and not ipath.startswith(path + "/"):
                return False
        keys = it.get("peso_keys") or []
        if peso and peso not in keys:
            return False
        if ap == "granel" and "kg:1" not in keys:
            return False
        if ap == "saco" and not any(k and k != "kg:1" for k in keys):
            return False
        if not q_tokens:
            return True
        blob = _fold(
            " ".join(
                [
                    it.get("nome") or "",
                    it.get("marca") or "",
                    it.get("peso_texto") or "",
                    " ".join(
                        str((e.get("rotulo") or "") + " " + (e.get("nome") or ""))
                        for e in it.get("embalagens") or []
                    ),
                ]
            )
        )
        col = blob.replace(" ", "")
        for tok in q_tokens:
            if tok in blob or tok in col:
                continue
            if tok.isdigit() and (tok + "kg" in blob or tok + "kg" in col):
                continue
            return False
        return True

    filtrados = [it for it in itens if _ok(it)]
    pagina = filtrados[offset : offset + limite]
    resp = JsonResponse(
        {
            "ok": True,
            "total": len(filtrados),
            "offset": offset,
            "has_more": offset + len(pagina) < len(filtrados),
            "itens": [_item_publico(it) for it in pagina],
        }
    )
    if not cfg.publicado:
        resp["Cache-Control"] = "private, no-store"
    return resp


@require_GET
def catalogo_logo_view(request):
    """Logo da loja em arquivo, para a home não carregar a imagem dentro da página."""
    cfg = obter_config_catalogo()
    b64 = (cfg.logo_base64 or "").strip()
    if not b64:
        return HttpResponse(status=404)
    try:
        raw = base64.b64decode(b64, validate=False)
    except Exception:
        return HttpResponse(status=404)
    if not raw:
        return HttpResponse(status=404)
    mime = (cfg.logo_mime or "image/png").strip() or "image/png"
    try:
        from io import BytesIO

        from PIL import Image

        im = Image.open(BytesIO(raw))
        im.thumbnail((480, 240), Image.Resampling.LANCZOS)
        buf = BytesIO()
        if im.mode not in ("RGB", "L"):
            im = im.convert("RGBA")
            fundo = Image.new("RGB", im.size, (255, 255, 255))
            fundo.paste(im, mask=im.split()[-1])
            im = fundo
        im.save(buf, format="JPEG", quality=80, optimize=True)
        raw = buf.getvalue()
        mime = "image/jpeg"
    except Exception:
        pass
    resp = HttpResponse(raw, content_type=mime)
    resp["Cache-Control"] = "public, max-age=86400"
    return resp


@require_GET
def catalogo_og_image_view(request):
    """Cartão 1200×630 com logo centralizada (sem cortar) — preview WhatsApp/Facebook."""
    cfg = obter_config_catalogo()
    b64 = (cfg.logo_base64 or "").strip()
    if not b64:
        return HttpResponse(status=404)
    try:
        raw = base64.b64decode(b64, validate=False)
    except Exception:
        return HttpResponse(status=404)
    if not raw:
        return HttpResponse(status=404)
    cor = (cfg.cor_secundaria or "").strip() or "#ecfdf5"
    card = montar_imagem_og_preview(
        raw,
        cor_fundo=cor,
        faixa_texto="Delivery de ração",
    )
    if not card:
        # Fallback: logo crua (pior no crop, mas melhor que 404)
        mime = (cfg.logo_mime or "image/png").strip() or "image/png"
        if mime == "image/jpg":
            mime = "image/jpeg"
        resp = HttpResponse(raw, content_type=mime)
        resp["Cache-Control"] = "public, max-age=3600"
        return resp
    resp = HttpResponse(card, content_type="image/jpeg")
    resp["Cache-Control"] = "public, max-age=3600"
    return resp


def _catalogo_pedido_token(pedido_id: int) -> str:
    from django.core.signing import TimestampSigner

    return TimestampSigner(salt="catalogo-pedido-ok").sign(str(int(pedido_id)))


def _pedido_de_token_catalogo(token: str, *, max_age: int = 60 * 60 * 24):
    from django.core.signing import BadSignature, SignatureExpired, TimestampSigner

    raw = str(token or "").strip()
    if not raw:
        return None
    try:
        pk_s = TimestampSigner(salt="catalogo-pedido-ok").unsign(raw, max_age=max_age)
        pk = int(pk_s)
    except (BadSignature, SignatureExpired, TypeError, ValueError):
        return None
    return PedidoEntrega.objects.filter(pk=pk, origem="catalogo").first()


@ensure_csrf_cookie
def catalogo_pedido_ok_view(request):
    cfg = obter_config_catalogo()
    pedido = None
    token = str(request.GET.get("t") or "").strip()
    if token:
        pedido = _pedido_de_token_catalogo(token)
    else:
        # Legado ?id= só se a sessão que criou o pedido ainda estiver viva.
        try:
            pk = int(request.GET.get("id") or 0)
        except (TypeError, ValueError):
            pk = 0
        if pk and int(request.session.get("catalogo_pedido_ok_id") or 0) == pk:
            pedido = PedidoEntrega.objects.filter(pk=pk, origem="catalogo").first()
    wa = extrair_whatsapp_digits(cfg.whatsapp_contato) or extrair_whatsapp_digits(settings.PDV_ENTREGA_WHATSAPP)
    if len(wa) in (10, 11):
        wa = "55" + wa
    resp = render(
        request,
        "produtos/catalogo/catalogo_pedido_ok.html",
        {"config": cfg, "pedido": pedido, "whatsapp_digits": wa},
    )
    resp["Cache-Control"] = "private, no-store"
    return resp


def _resposta_erro_catalogo(erro):
    resposta = JsonResponse({"ok": False, "erro": erro.mensagem}, status=erro.status)
    resposta["Cache-Control"] = "private, no-store"
    if erro.status == 429:
        resposta["Retry-After"] = "60"
    return resposta


@require_POST
def api_catalogo_pedido(request):
    cfg = obter_config_catalogo()
    if not cfg.publicado and not _staff(request.user):
        return JsonResponse({"ok": False, "erro": "Catálogo indisponível no momento."}, status=403)
    try:
        pedido = receber_pedido_catalogo(request, cfg)
    except ErroPedidoCatalogo as erro:
        return _resposta_erro_catalogo(erro)
    token = _catalogo_pedido_token(pedido.pk)
    request.session["catalogo_pedido_ok_id"] = int(pedido.pk)
    request.session.modified = True
    resp = JsonResponse(
        {
            "ok": True,
            "id": pedido.pk,
            "token": token,
            "redirect": f"/catalogo/pedido-ok/?t={token}",
        }
    )
    resp["Cache-Control"] = "private, no-store"
    return resp


@require_POST
def api_catalogo_evento(request):
    visitante = visitante_catalogo(request)
    if not visitante or _staff(request.user):
        return HttpResponse(status=204)
    if not CatalogoDeliveryConfig.objects.filter(pk=1, publicado=True).exists():
        return HttpResponse(status=204)
    try:
        evento = ler_json_catalogo(request, 256).get("evento")
        if not isinstance(evento, str) or evento not in EVENTOS:
            raise ErroPedidoCatalogo("Evento inválido.")
        limitar_catalogo(request, "evento", por_ip=300, por_navegador=90)
    except ErroPedidoCatalogo as erro:
        return _resposta_erro_catalogo(erro)
    registrar_evento_catalogo(visitante, evento)
    return HttpResponse(status=204)


@require_POST
def api_catalogo_localizacao(request):
    """GPS do cliente → Plus Code e endereço conferido no servidor."""
    cfg = obter_config_catalogo()
    if not cfg.publicado and not _staff(request.user):
        return JsonResponse({"ok": False, "erro": "Catálogo indisponível."}, status=503)
    try:
        body = ler_json_catalogo(request, 512)
        limitar_catalogo(request, "localizacao", por_ip=60, por_navegador=8)
        lat = float(body.get("lat"))
        lng = float(body.get("lng"))
        loc = localizacao_de_latlng(lat, lng, conferir_regiao=True)
    except ErroPedidoCatalogo as erro:
        return _resposta_erro_catalogo(erro)
    except (TypeError, ValueError, OverflowError):
        return JsonResponse({"ok": False, "erro": "Coordenadas inválidas."}, status=400)
    except Exception:
        logger.exception("catalogo GPS: falha ao obter endereço")
        return JsonResponse({"ok": False, "erro": "Não foi possível obter o endereço."}, status=502)
    loc["bairro"] = bairro_catalogo(loc["bairro"])
    try:
        conferir_municipio(uf=loc["uf"], cidade=loc["cidade"])
        if loc["bairro"]:
            conferir_cobertura(cfg.cobertura_entrega, uf=loc["uf"], cidade=loc["cidade"], bairro=loc["bairro"])
    except ValueError as exc:
        return _resposta_erro_catalogo(ErroPedidoCatalogo(str(exc), 422))
    token = signing.dumps({**loc, "regiao_conferida": True}, salt=GEO_SALT)
    resposta = JsonResponse({"ok": True, **loc, "localizacao_token": token})
    resposta["Cache-Control"] = "private, no-store"
    return resposta


@login_required(login_url="/entrar/")
@user_passes_test(_staff)
@require_GET
def api_catalogo_saldo_produto(request):
    """Saldo operacional de 1 produto — aba Delivery no cadastro (só staff)."""
    pid = str(request.GET.get("id") or "").strip()
    if not pid:
        return JsonResponse({"ok": False, "erro": "id obrigatório"}, status=400)
    try:
        from produtos.catalogo_delivery_util import _saldo_centros_do_mapa
        from produtos.estoque_saldo_agro_util import mapa_saldos_operacionais_agro

        m = mapa_saldos_operacionais_agro([pid])
        sc, sv = _saldo_centros_do_mapa(m.get(pid))
        return JsonResponse(
            {
                "ok": True,
                "saldo_centro": round(sc, 3),
                "saldo_vila": round(sv, 3),
                "saldo_total": round(sc + sv, 3),
            }
        )
    except Exception:
        import logging

        logging.getLogger(__name__).exception("catalogo saldo leitura falhou pid_len=%s", len(pid))
        return JsonResponse({"ok": False, "erro": "Indisponível temporariamente"}, status=503)


@login_required(login_url="/entrar/")
@user_passes_test(_staff)
@require_GET
def api_catalogo_embalagens_busca(request):
    """Staff: busca produtos Delivery para vincular embalagens no card."""
    q = str(request.GET.get("q") or "").strip()
    itens = listar_produtos_delivery_para_vinculo(q=q, limite=40)
    return JsonResponse({"ok": True, "itens": itens})


@require_GET
def api_catalogo_cliente(request):
    """Visitante sem verificação: não revela cadastro nem se o telefone existe."""
    digits = extrair_whatsapp_digits(request.GET.get("telefone") or "")
    if len(digits) < 10:
        resp = JsonResponse({"ok": False, "erro": "Telefone inválido"}, status=400)
        resp["Cache-Control"] = "private, no-store"
        return resp
    # Caminho padrão = formulário manual / preenchimento nativo do aparelho.
    resp = JsonResponse({"ok": True, "preenchimento": "manual"})
    resp["Cache-Control"] = "private, no-store"
    return resp


@require_GET
def api_catalogo_categorias(request):
    """Lista categorias/sub para selects da aba Delivery (cadastro)."""
    return JsonResponse({"ok": True, "categorias": listar_categorias_arvore(so_ativas=True)})


@login_required(login_url="/entrar/")
@user_passes_test(_staff, login_url="/entrar/")
@require_POST
def api_catalogo_categoria_criar(request):
    """Cria categoria ou subcategoria sem sair do modal de produto (estilo iFood)."""
    try:
        payload = json.loads(request.body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    nome = (payload.get("nome") or request.POST.get("nome") or "").strip()[:80]
    if not nome:
        return JsonResponse({"ok": False, "erro": "Informe o nome."}, status=400)
    parent = None
    parent_raw = payload.get("parent_id") if "parent_id" in payload else request.POST.get("parent_id")
    if parent_raw not in (None, "", 0, "0"):
        try:
            parent = (
                CatalogoDeliveryCategoria.objects.filter(pk=int(parent_raw), ativo=True)
                .select_related(
                    "parent",
                    "parent__parent",
                    "parent__parent__parent",
                    "parent__parent__parent__parent",
                )
                .first()
            )
        except (TypeError, ValueError):
            parent = None
        if parent is None:
            return JsonResponse(
                {"ok": False, "erro": "Categoria pai inválida."},
                status=400,
            )
        if profundidade_por_parent_id(parent) > CATALOGO_MAX_NIVEIS:
            return JsonResponse(
                {
                    "ok": False,
                    "erro": f"Máximo {CATALOGO_MAX_NIVEIS} níveis de categoria.",
                },
                status=400,
            )
    try:
        ordem = int(payload.get("ordem") or request.POST.get("ordem") or 0)
    except (TypeError, ValueError):
        ordem = 0
    cor = normalizar_cor_categoria(
        payload.get("cor") if "cor" in payload else request.POST.get("cor") or ""
    )
    cat = CatalogoDeliveryCategoria.objects.create(
        nome=nome,
        slug=slugify_categoria(nome),
        ordem=max(0, min(ordem, 9999)),
        ativo=True,
        parent=parent,
        cor=cor,
    )
    return JsonResponse(
        {
            "ok": True,
            "categoria": {
                "id": cat.pk,
                "nome": cat.nome,
                "slug": cat.slug,
                "parent_id": cat.parent_id,
                "cor": cat.cor or "",
                "imagem": url_imagem_categoria(cat),
            },
            "categorias": listar_categorias_arvore(so_ativas=True),
        }
    )


@login_required(login_url="/entrar/")
@user_passes_test(_staff, login_url="/entrar/")
@require_POST
def api_catalogo_categoria_excluir(request):
    """Exclui categoria (e filhos) criada por engano — limpa vínculos nos produtos."""
    try:
        payload = json.loads(request.body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = {}
    if not isinstance(payload, dict):
        payload = {}
    try:
        pk = int(payload.get("id") or payload.get("cat_id") or request.POST.get("id") or 0)
    except (TypeError, ValueError):
        pk = 0
    if pk <= 0:
        return JsonResponse({"ok": False, "erro": "Informe a categoria."}, status=400)
    try:
        resumo = excluir_categoria_catalogo(pk)
    except ValueError as exc:
        return JsonResponse({"ok": False, "erro": str(exc)}, status=404)
    except Exception as exc:
        return JsonResponse(
            {"ok": False, "erro": f"Não foi possível excluir: {exc}"[:180]},
            status=500,
        )
    return JsonResponse(
        {
            "ok": True,
            "resumo": resumo,
            "categorias": listar_categorias_arvore(so_ativas=True),
        }
    )


@login_required(login_url="/entrar/")
@user_passes_test(_staff, login_url="/entrar/")
@require_POST
def api_catalogo_categoria_foto(request):
    """Capa e/ou cor do card — qualquer nível da árvore. Aceita JSON ou multipart."""
    import base64

    pk = 0
    remover = False
    raw = b""
    mime_in = "image/jpeg"
    cor_in = None
    tem_imagem = False

    ct = (request.content_type or "").split(";")[0].strip().lower()
    if ct == "multipart/form-data" or request.FILES:
        try:
            pk = int(request.POST.get("id") or request.POST.get("cat_id") or 0)
        except (TypeError, ValueError):
            pk = 0
        remover = request.POST.get("remover") in ("1", "true", "True", "on")
        if "cor" in request.POST:
            cor_in = request.POST.get("cor")
        f = request.FILES.get("cat_foto") or request.FILES.get("foto") or request.FILES.get("file")
        if f and not remover:
            raw = f.read()
            mime_in = (getattr(f, "content_type", None) or "image/jpeg")[:40]
            tem_imagem = True
    else:
        try:
            payload = json.loads(request.body.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
        try:
            pk = int(payload.get("id") or 0)
        except (TypeError, ValueError):
            pk = 0
        remover = bool(payload.get("remover"))
        if "cor" in payload:
            cor_in = payload.get("cor")
        if not remover and payload.get("imagem_base64"):
            b64_in = str(payload.get("imagem_base64") or "")
            b64_clean, mime_guess = _strip_data_url(b64_in)
            mime_in = str(payload.get("imagem_mime") or mime_guess or "image/jpeg")[:40]
            try:
                raw = base64.b64decode(b64_clean, validate=False)
            except Exception:
                return JsonResponse({"ok": False, "erro": "Base64 inválido."}, status=400)
            tem_imagem = True

    cat = CatalogoDeliveryCategoria.objects.filter(pk=pk).first()
    if not cat:
        return JsonResponse(
            {"ok": False, "erro": "Categoria não encontrada."},
            status=404,
        )
    try:
        if cor_in is not None:
            salvar_cor_categoria(cat, str(cor_in or ""))
            cat.refresh_from_db(fields=["cor"])

        if remover:
            salvar_foto_categoria(cat, "", "")
            cat.refresh_from_db(fields=["imagem_base64", "imagem_mime"])
            return JsonResponse(
                {
                    "ok": True,
                    "imagem": "",
                    "cor": cat.cor or "",
                    "cat_id": cat.pk,
                }
            )

        if not tem_imagem and cor_in is not None:
            return JsonResponse(
                {
                    "ok": True,
                    "cat_id": cat.pk,
                    "cor": cat.cor or "",
                    "imagem": url_imagem_categoria(cat),
                }
            )

        if not raw:
            return JsonResponse({"ok": False, "erro": "Nenhuma imagem recebida."}, status=400)
        if len(raw) > 6 * 1024 * 1024:
            return JsonResponse({"ok": False, "erro": "Arquivo acima de 6 MB."}, status=400)

        raw_ok, mime = comprimir_imagem_upload(raw, max_lado=1000, qualidade=80)
        if not raw_ok or len(raw_ok) > 900 * 1024:
            return JsonResponse(
                {"ok": False, "erro": "Não deu para comprimir. Use JPG 800×600."},
                status=400,
            )
        b64 = base64.b64encode(raw_ok).decode("ascii")
        salvar_foto_categoria(cat, b64, mime)
        cat.refresh_from_db(fields=["imagem_base64", "imagem_mime"])
        if not (cat.imagem_base64 or "").strip():
            return JsonResponse({"ok": False, "erro": "Gravou vazio no banco."}, status=500)
        return JsonResponse(
            {
                "ok": True,
                "cat_id": cat.pk,
                "cor": cat.cor or "",
                "imagem": data_url_imagem_categoria(cat),
                "bytes": len(raw_ok),
            }
        )
    except Exception as exc:
        return JsonResponse(
            {"ok": False, "erro": f"{type(exc).__name__}: {exc}"[:200]},
            status=500,
        )


@require_GET
def catalogo_categoria_imagem_view(request, pk: int):
    """Bytes da capa da categoria (vitrine / gestão)."""
    cat = CatalogoDeliveryCategoria.objects.filter(pk=int(pk or 0)).first()
    if not cat or not (cat.imagem_base64 or "").strip():
        return HttpResponse(status=404)
    import base64

    try:
        raw = base64.b64decode(cat.imagem_base64, validate=False)
    except Exception:
        return HttpResponse(status=404)
    if not raw:
        return HttpResponse(status=404)
    mime = (cat.imagem_mime or "image/jpeg").strip() or "image/jpeg"
    if mime == "image/jpg":
        mime = "image/jpeg"
    resp = HttpResponse(raw, content_type=mime)
    resp["Cache-Control"] = "public, max-age=3600"
    return resp


@login_required(login_url="/entrar/")
@user_passes_test(_staff, login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def catalogo_gestao_view(request):
    cfg = obter_config_catalogo()
    msg = request.GET.get("msg") or ""
    erro = (request.GET.get("erro") or "").strip()[:200]

    if request.method == "POST":
        acao = (request.POST.get("acao") or "salvar_loja").strip()

        if acao == "salvar_fretes":
            from urllib.parse import quote

            try:
                cfg.fretes_bairro = ler_fretes_bairro_campos(request.POST)
            except ValueError as exc:
                return redirect("/catalogo/gestao/?erro=" + quote(str(exc)))
            cfg.save(update_fields=["fretes_bairro", "atualizado_em"])
            return redirect("/catalogo/gestao/?msg=fretes")

        if acao == "salvar_cobertura":
            from urllib.parse import quote

            try:
                cfg.cobertura_entrega = interpretar_cobertura(request.POST.get("cobertura_entrega", ""))
            except ValueError as exc:
                return redirect("/catalogo/gestao/?erro=" + quote(str(exc)))
            cfg.save(update_fields=["cobertura_entrega", "atualizado_em"])
            return redirect("/catalogo/gestao/?msg=cobertura")

        if acao == "salvar_loja":
            cfg.nome_loja = (request.POST.get("nome_loja") or "GM Agro").strip()[:100] or "GM Agro"
            cfg.whatsapp_contato = "".join(
                c for c in (request.POST.get("whatsapp_contato") or "") if c.isdigit()
            )[:20]
            cfg.mensagem_boas_vindas = (request.POST.get("mensagem_boas_vindas") or "").strip()[:2000]
            cfg.area_entrega = (request.POST.get("area_entrega") or "").strip()[:300]
            cfg.rotulo_loja_1 = (request.POST.get("rotulo_loja_1") or "Centro").strip()[:80]
            cfg.endereco_loja_1 = (request.POST.get("endereco_loja_1") or "").strip()[:320]
            cfg.rotulo_loja_2 = (request.POST.get("rotulo_loja_2") or "Vila Elias").strip()[:80]
            cfg.endereco_loja_2 = (request.POST.get("endereco_loja_2") or "").strip()[:320]
            if cfg.endereco_loja_1:
                cfg.endereco_loja = cfg.endereco_loja_1
            cfg.cor_primaria = _hex_cor(request.POST.get("cor_primaria"), "#059669")
            cfg.cor_secundaria = _hex_cor(request.POST.get("cor_secundaria"), "#fff7ed")
            cfg.publicado = request.POST.get("publicado") in ("1", "on", "true", "True")
            hp = (request.POST.get("home_primeiro") or "").strip()
            if hp not in (
                CatalogoDeliveryConfig.HOME_PRIMEIRO_CATEGORIAS,
                CatalogoDeliveryConfig.HOME_PRIMEIRO_DESTAQUES,
            ):
                hp = CatalogoDeliveryConfig.HOME_PRIMEIRO_CATEGORIAS
            cfg.home_primeiro = hp
            cfg.save(update_fields=[
                "nome_loja", "whatsapp_contato", "mensagem_boas_vindas", "area_entrega",
                "rotulo_loja_1", "endereco_loja_1", "rotulo_loja_2", "endereco_loja_2",
                "endereco_loja", "cor_primaria", "cor_secundaria", "publicado", "home_primeiro", "atualizado_em",
            ])
            if request.POST.get("remover_logo"):
                salvar_logo_loja(cfg, "", "")
            else:
                f = request.FILES.get("logo_loja")
                if f:
                    if f.size > 1200 * 1024:
                        erro = "Logo muito grande (máx. ~1,2 MB)."
                    else:
                        import base64

                        raw = f.read()
                        mime = (getattr(f, "content_type", None) or "image/png")[:40]
                        salvar_logo_loja(cfg, base64.b64encode(raw).decode("ascii"), mime)
            if erro:
                pass
            else:
                return redirect("/catalogo/gestao/?msg=loja")

        if acao == "nova_categoria":
            nome = (request.POST.get("cat_nome") or "").strip()[:80]
            parent_raw = (request.POST.get("cat_parent") or "").strip()
            parent = None
            if parent_raw:
                try:
                    parent = (
                        CatalogoDeliveryCategoria.objects.filter(pk=int(parent_raw))
                        .select_related(
                            "parent",
                            "parent__parent",
                            "parent__parent__parent",
                            "parent__parent__parent__parent",
                        )
                        .first()
                    )
                except (TypeError, ValueError):
                    parent = None
                if parent and profundidade_por_parent_id(parent) > CATALOGO_MAX_NIVEIS:
                    parent = None
                    erro = f"Máximo {CATALOGO_MAX_NIVEIS} níveis de categoria."
            if not nome:
                erro = "Informe o nome da categoria."
            elif not erro:
                CatalogoDeliveryCategoria.objects.create(
                    nome=nome,
                    slug=slugify_categoria(nome),
                    ordem=int(request.POST.get("cat_ordem") or 0) or 0,
                    ativo=True,
                    parent=parent,
                )
                return redirect("/catalogo/gestao/?msg=cat")

        if acao == "toggle_categoria":
            try:
                pk = int(request.POST.get("cat_id") or 0)
            except (TypeError, ValueError):
                pk = 0
            cat = get_object_or_404(CatalogoDeliveryCategoria, pk=pk)
            cat.ativo = not cat.ativo
            cat.save(update_fields=["ativo"])
            return redirect("/catalogo/gestao/?msg=cat")

        if acao == "excluir_categoria":
            from urllib.parse import quote

            try:
                pk = int(request.POST.get("cat_id") or 0)
            except (TypeError, ValueError):
                pk = 0
            try:
                resumo = excluir_categoria_catalogo(pk)
            except ValueError as exc:
                return redirect("/catalogo/gestao/?erro=" + quote(str(exc)[:180]))
            except Exception as exc:
                return redirect(
                    "/catalogo/gestao/?erro="
                    + quote(f"Não foi possível excluir: {exc}"[:180])
                )
            return redirect(
                "/catalogo/gestao/?msg=cat_del&nome="
                + quote((resumo.get("nome") or "")[:80])
            )

        if acao == "foto_categoria":
            from urllib.parse import quote

            try:
                pk = int(request.POST.get("cat_id") or 0)
            except (TypeError, ValueError):
                pk = 0
            cat = CatalogoDeliveryCategoria.objects.filter(pk=pk).first()
            if not cat:
                return redirect("/catalogo/gestao/?erro=" + quote("Categoria inválida para capa."))
            if request.POST.get("remover_foto"):
                salvar_foto_categoria(cat, "", "")
                return redirect("/catalogo/gestao/?msg=foto")
            f = request.FILES.get("cat_foto")
            if not f:
                return redirect(
                    "/catalogo/gestao/?erro="
                    + quote("Nenhuma imagem chegou ao servidor. Escolha o arquivo e toque em «Foto card».")
                )
            try:
                import base64

                raw = f.read()
                if not raw:
                    return redirect("/catalogo/gestao/?erro=" + quote("Arquivo de imagem vazio."))
                # Aceita até ~4 MB bruto; comprime para JPEG leve antes de gravar
                if len(raw) > 4 * 1024 * 1024:
                    return redirect(
                        "/catalogo/gestao/?erro="
                        + quote("Foto muito grande (máx. ~4 MB). Reduza e tente de novo.")
                    )
                raw_ok, mime = comprimir_imagem_upload(raw, max_lado=1000, qualidade=80)
                if len(raw_ok) > 1200 * 1024:
                    return redirect(
                        "/catalogo/gestao/?erro="
                        + quote("Mesmo comprimida a foto ficou grande. Use JPG 800×600.")
                    )
                b64 = base64.b64encode(raw_ok).decode("ascii")
                salvar_foto_categoria(cat, b64, mime)
                cat.refresh_from_db(fields=["imagem_base64", "imagem_mime"])
                if not (cat.imagem_base64 or "").strip():
                    return redirect(
                        "/catalogo/gestao/?erro="
                        + quote("Gravação falhou (campo vazio). Tente JPG menor.")
                    )
            except Exception as exc:
                return redirect(
                    "/catalogo/gestao/?erro="
                    + quote(f"Erro ao salvar foto: {type(exc).__name__}: {exc}"[:180])
                )
            return redirect("/catalogo/gestao/?msg=foto")

    if msg == "loja":
        msg = "Dados da loja salvos."
    elif msg == "cat":
        msg = "Categorias atualizadas."
    elif msg == "cat_del":
        nome_del = (request.GET.get("nome") or "").strip()[:80]
        msg = (
            f"Categoria «{nome_del}» excluída (incluindo subníveis, se houver)."
            if nome_del
            else "Categoria excluída."
        )
    elif msg == "fretes":
        msg = "Fretes por bairro salvos."
    elif msg == "cobertura":
        msg = "Área atendida salva."
    elif msg == "foto":
        msg = "Foto da categoria salva."
    else:
        msg = ""

    periodos = {"7": 7, "30": 30, "90": 90}
    dias = periodos.get(request.GET.get("periodo"), 30)
    qtd = len(listar_itens_catalogo(incluir_ocultos_estoque=True))
    return render(
        request,
        "produtos/catalogo/catalogo_gestao.html",
        {
            "config": cfg,
            "msg": msg,
            "erro": erro,
            "qtd_produtos_marcados": qtd,
            "grupos_frete": [
                ("Bairros urbanos", linhas_fretes_bairro(BAIRROS_JACUPI_URBANOS, cfg.fretes_bairro)),
                ("Localidades rurais", linhas_fretes_bairro(BAIRROS_JACUPI_RURAIS, cfg.fretes_bairro)),
            ],
            "cobertura_texto": "\n".join("; ".join(regra) for regra in cfg.cobertura_entrega),
            "periodo": dias,
            "indicadores": indicadores_catalogo(dias),
            "categorias": listar_categorias_arvore(so_ativas=False),
            "categorias_raiz": listar_categorias_arvore(so_ativas=True),
            "categorias_pai_opts": opcoes_pai_categoria(so_ativas=True),
        },
    )
