"""Medidas da embalagem no cadastro (aba Config). Sem tabela nova."""

from __future__ import annotations

from django.db import transaction

EXPOSICOES = {"tray": "Bandeja", "hook": "Gancho", "either": "Pode usar os dois"}


def _numero(valor):
    if isinstance(valor, bool) or valor is None:
        return None
    if isinstance(valor, (int, float)):
        numero = float(valor)
    else:
        texto = str(valor).strip().replace(",", ".")
        if not texto:
            return None
        try:
            numero = float(texto)
        except ValueError:
            return None
    if numero != numero or numero <= 0 or numero > 400:
        return None
    return round(numero, 2)


def _inteiro(valor):
    numero = _numero(valor)
    if numero is None or numero > 999 or abs(numero - round(numero)) > 0.001:
        return None
    return int(round(numero))


def ler_planograma(extras) -> dict | None:
    bruto = extras.get("planograma") if isinstance(extras, dict) else None
    if not isinstance(bruto, dict):
        return None
    largura = _numero(bruto.get("largura_cm"))
    altura = _numero(bruto.get("altura_cm"))
    profundidade = _numero(bruto.get("profundidade_cm"))
    exposicao = str(bruto.get("exposicao") or "").strip()
    unidades = _inteiro(bruto.get("unidades"))
    if not largura or not altura or not profundidade or exposicao not in EXPOSICOES or not unidades:
        return None
    return {
        "largura_cm": largura,
        "altura_cm": altura,
        "profundidade_cm": profundidade,
        "exposicao": exposicao,
        "unidades": unidades,
    }


def aplicar_planograma_em_extras(extras: dict, dados) -> str | None:
    """Grava ou apaga o bloco. Vazio apaga. Dado pela metade recusa."""
    if not isinstance(extras, dict):
        return "Cadastro inválido."
    if dados is None or dados == "" or dados == {}:
        extras.pop("planograma", None)
        return None
    if not isinstance(dados, dict):
        return "Medidas inválidas."
    vazio = not any(str(dados.get(chave) or "").strip() for chave in (
        "largura_cm", "altura_cm", "profundidade_cm", "exposicao", "unidades",
    ))
    if vazio:
        extras.pop("planograma", None)
        return None
    bloco = ler_planograma({"planograma": dados})
    if not bloco:
        return "Informe largura, altura, profundidade, exposição e unidades."
    extras["planograma"] = bloco
    return None


@transaction.atomic
def gravar_medidas_planograma(produto_id: str, dados) -> str | None:
    from produtos.models import ProdutoGestaoOverlayAgro

    pid = str(produto_id or "").strip()[:64]
    if not pid:
        return "Produto obrigatório."
    ov, _created = ProdutoGestaoOverlayAgro.objects.select_for_update().get_or_create(
        produto_externo_id=pid,
        defaults={"cadastro_extras": {}},
    )
    extras = dict(ov.cadastro_extras) if isinstance(ov.cadastro_extras, dict) else {}
    erro = aplicar_planograma_em_extras(extras, dados)
    if erro:
        return erro
    ov.cadastro_extras = extras
    ov.save(update_fields=["cadastro_extras", "atualizado_em"])
    return None
