"""Lista de sugestões de NCM ainda pendentes. Só leitura. Sem aprovação em lote."""
from __future__ import annotations

from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.views.decorators.http import require_GET

from produtos.models import Produto, ProdutoGestaoOverlayAgro


@login_required
@require_GET
def api_ncm_pendencias(request):
    from produtos.catalogo_agro import ids_produto_inativo

    nomes = dict(Produto.objects.values_list("produto_externo_id", "nome"))
    itens = []
    total = 0
    overlays = list(
        ProdutoGestaoOverlayAgro.objects.all().only(
            "produto_externo_id", "cadastro_extras", "ativo_exibicao"
        )
    )
    fora = ids_produto_inativo([ov.produto_externo_id for ov in overlays])
    for ov in overlays:
        if ov.ativo_exibicao is False or str(ov.produto_externo_id or "") in fora:
            continue
        ex = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
        sugestoes = ex.get("ncm_sugestoes")
        if not isinstance(sugestoes, dict):
            continue
        for chave, item in sugestoes.items():
            if not isinstance(item, dict):
                continue
            if str(item.get("status") or "") != "pendente":
                continue
            total += 1
            if len(itens) >= 30:
                continue
            itens.append(
                {
                    "id": ov.produto_externo_id,
                    "nome": nomes.get(ov.produto_externo_id) or ov.produto_externo_id,
                    "chave": str(chave),
                    "ncm_sugerido": str(item.get("ncm") or ""),
                    "status": "pendente",
                }
            )
    return JsonResponse(
        {
            "ok": True,
            "total": total,
            "itens": itens,
            "aprovacao_em_massa": False,
        }
    )
