"""Vínculo interno e conferência no PDV. Não serializar na API pública."""
import re
import unicodedata
from difflib import SequenceMatcher

from django.db import connection, transaction
from django.db.models import Q

from .cliente_whatsapp_util import extrair_whatsapp_digits
from .models import ClienteAgro, PedidoEntrega


def telefones(numero):
    d = extrair_whatsapp_digits(numero)
    if len(d) in (12, 13) and d.startswith("55"):
        d = d[2:]
    if len(d) not in (10, 11):
        return set()
    variantes = {d}
    # Apenas celulares antigos. Nunca cortar um dígito do DDD ou de um fixo.
    if len(d) == 10 and d[2] in "6789":
        variantes.add(d[:2] + "9" + d[2:])
    if len(d) == 11 and d[2] == "9" and d[3] in "6789":
        variantes.add(d[:2] + d[3:])
    return variantes | {"55" + v for v in variantes}


def candidatos(numero):
    numeros = telefones(numero)
    if not numeros:
        return ClienteAgro.objects.none()
    # Inclui importações legadas com máscara.
    filtro = Q(whatsapp__in=numeros)
    for d in numeros:
        filtro |= Q(whatsapp__regex=r"^[^0-9]*" + r"[^0-9]*".join(d) + r"[^0-9]*$")
    return ClienteAgro.objects.filter(filtro, ativo=True).order_by("pk")


@transaction.atomic
def vincular(nome, telefone):
    if not telefones(telefone):
        return None, False
    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))",
                           ["catalogo:" + min(telefones(telefone))])
    encontrados = list(candidatos(telefone)[:2])
    if len(encontrados) > 1:
        return None, False
    if encontrados:
        return encontrados[0], False
    digits = extrair_whatsapp_digits(telefone)
    return ClienteAgro.objects.create(whatsapp=digits, nome=nome[:200] or digits), True


def chave(valor):
    texto = unicodedata.normalize("NFD", valor or "").casefold()
    return " ".join("".join(c for c in texto if not unicodedata.combining(c)).split())


def rua(valor):
    return re.sub(r"^av\.?\s+", "avenida ", re.sub(r"^r\.?\s+", "rua ", chave(valor)))


CAMPOS = ("logradouro", "numero", "complemento", "bairro", "cidade", "uf", "cep")


def comparar(dados, cli):
    if not dados or not cli.logradouro or not cli.numero or not dados.get("numero"):
        return "incompleto"
    a, b = rua(dados.get("logradouro")), rua(cli.logradouro)
    if not a or not b:
        return "incompleto"
    if any(chave(dados.get(k)) != chave(getattr(cli, k)) for k in ("bairro", "cidade", "uf")
           if getattr(cli, k)):
        return "diferente"
    if a != b and SequenceMatcher(None, a, b).ratio() < .85:
        return "diferente"
    for k in ("numero", "complemento"):
        if chave(dados.get(k)) != chave(getattr(cli, k)):
            return k
    if not cli.bairro or not cli.cidade:
        return "incompleto"
    return "confere" if a == b else "semelhante"


def conferencia(ent):
    cli = ent.cliente_agro
    info = ent.conferencia_catalogo or {}
    if not cli:
        return {"tipo": "compartilhado", "opcoes": list(
            candidatos(ent.telefone).values("id", "nome"))}
    tipo = "novo" if info.get("novo") and not cli.endereco else comparar(info.get("pedido"), cli)
    return {"tipo": tipo, "cadastro": cli.endereco, "decisao": info.get("decisao"),
            "manual": bool(info.get("pedido") and not ent.plus_code and not ent.maps_url_manual),
            "cliente": cli.pk}


@transaction.atomic
def decidir(pk, body, user):
    ent = PedidoEntrega.objects.select_for_update().get(
        pk=pk, origem="catalogo", aguarda_pagamento_pdv=True)
    info = dict(ent.conferencia_catalogo or {})
    acao = body.get("acao")
    if info.get("decisao"):
        raise ValueError("Pedido já conferido. Atualize a lista.")
    if acao == "vincular" and not ent.cliente_agro_id:
        ent.cliente_agro = candidatos(ent.telefone).get(pk=int(body["cliente"]))
        info["vinculado_por"] = user.pk
    else:
        cli = ClienteAgro.objects.select_for_update().get(pk=ent.cliente_agro_id)
        if body.get("cliente") != cli.pk or body.get("cadastro") != cli.endereco:
            raise ValueError("O cadastro mudou. Atualize a lista.")
        dados = info.get("pedido")
        if acao == "cadastro" and conferencia(ent)["manual"] and comparar(dados, cli) == "semelhante":
            # Corrige apenas a grafia da rua. Preserva frete, número e complemento.
            ent.endereco_linha = cli.logradouro + ent.endereco_linha[len(dados["logradouro"]):]
            if len(ent.endereco_linha) > 500:
                raise ValueError("Endereço muito longo.")
        elif acao == "atualizar" and conferencia(ent)["manual"]:
            if not (user.is_staff or user.has_perm("produtos.change_clienteagro")):
                raise ValueError("Peça a um responsável pelo cadastro.")
            if body.get("confirmado") is not True:
                raise ValueError("Confirme com o cliente antes de atualizar.")
            info["anterior"] = {k: getattr(cli, k) for k in (
                *CAMPOS, "endereco", "plus_code", "maps_url_manual", "referencia_rural"
            )}
            cep_ficha = cli.cep
            for campo in CAMPOS:
                setattr(cli, campo, dados[campo])
            # Pedido manual do catálogo não traz CEP. Só troca se o pedido tiver.
            if not str(dados.get("cep") or "").strip():
                cli.cep = cep_ficha
            cli.plus_code = cli.maps_url_manual = cli.referencia_rural = ""
            cli.save(update_fields=[*CAMPOS, "plus_code", "maps_url_manual", "referencia_rural"])
        elif acao != "pedido":
            raise ValueError("Ação indisponível para este pedido.")
        info.update(decisao=acao, conferido_por=user.pk)
    ent.conferencia_catalogo = info
    ent.save(update_fields=["conferencia_catalogo", "cliente_agro", "endereco_linha"])
