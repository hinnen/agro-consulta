"""Repasse Vila → Centro — tela + APIs."""
from __future__ import annotations

import json
import logging
import re
from datetime import date
from decimal import Decimal

from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.shortcuts import render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_http_methods, require_POST
from django.db import transaction

from produtos.caixa_util import (
    obter_caixa_vila_aberto,
    obter_sessao_caixa_aberta_request,
    operador_label_de_pin,
    usuario_django_de_pin,
)
from produtos.models import MovimentoCaixa, RepasseCentroVilaAgro, RepasseVilaCentroAgro, TransferenciaCaixaLojasAgro
from produtos.cofrinho_calc_job_util import solicitar_atualizacao, snapshot_status
from produtos.repasse_vila_util import (
    calcular_disponivel,
    confirmar_repasse,
    confirmar_repasse_centro_vila,
    saldo_dinheiro_caixa_centro,
    serializar_repasse_centro_vila,
    fundo_troco_vila_config,
    historico_mes,
    listar_acumulado_detalhe,
    listar_log_reserva,
    listar_planos_repasse_config,
    nomes_planos_desconto_centro,
    obter_config,
    quitar_acumulado_zerar,
    reconstruir_deltas_acumulado,
    registrar_ajuste_acumulado,
    reserva_vila_desde_config,
    resumo_cofrinho_vila,
    saldo_dinheiro_caixa_vila,
    separar_reserva_diaria,
    registrar_uso_ou_ajuste_cofrinho,
    registrar_saldo_inicial_cofrinho,
    estornar_movimento_cofrinho,
    salvar_fundo_troco_vila,
    salvar_percentual_padrao,
    salvar_planos_desconto_centro,
    salvar_reserva_vila,
    serializar_repasse,
    listar_envios_periodo,
    validar_data_ref_repasse,
)

logger = logging.getLogger(__name__)


@login_required(login_url="/entrar/")
@require_POST
def api_transferencia_caixa_lojas(request):
    """Dois movimentos atômicos; mesma chave retorna o resultado já gravado."""
    from produtos.caixa_util import (
        obter_caixa_gaveta_aberto, obter_caixa_vila_aberto,
        obter_sessao_caixa_aberta_request, resumo_esperado_por_forma,
    )

    dados = _payload(request)
    if dados is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    chave = str(dados.get("chave") or "")
    sentido = str(dados.get("sentido") or "")
    quem = str(dados.get("quem_levou") or "").strip()
    try:
        valor = Decimal(str(dados.get("valor"))).quantize(Decimal("0.01"))
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor inválido"}, status=400)
    if not re.fullmatch(r"[a-f0-9-]{36}", chave) or sentido not in ("vila_centro", "centro_vila") or not 2 <= len(quem) <= 120 or not valor.is_finite() or valor <= 0 or valor > Decimal("99999.99"):
        return JsonResponse({"ok": False, "erro": "Confira o sentido, valor e quem levou."}, status=400)
    pin = str(dados.get("pin") or "").strip()
    ok_pin, _label, err_pin = operador_label_de_pin(pin)
    if not pin or not ok_pin:
        return JsonResponse({"ok": False, "erro": err_pin or "PIN inválido"}, status=400)

    with transaction.atomic():
        anterior = TransferenciaCaixaLojasAgro.objects.filter(chave=chave).first()
        if anterior:
            if anterior.sentido != sentido or anterior.valor != valor or anterior.quem_levou != quem:
                return JsonResponse({"ok": False, "erro": "Chave já usada para outra transferência."}, status=409)
            return JsonResponse({"ok": True, "id": anterior.pk, "ja_registrada": True, "valor": float(anterior.valor), "repasse": {"valor_total": float(anterior.valor)}})
        sessao_req = obter_sessao_caixa_aberta_request(request)
        if not sessao_req or sessao_req.ponto_caixa == "teste":
            return JsonResponse({"ok": False, "erro": "Abra um caixa de loja neste computador."}, status=400)
        origem = obter_caixa_vila_aberto() if sentido == "vila_centro" else obter_caixa_gaveta_aberto()
        destino = obter_caixa_gaveta_aberto() if sentido == "vila_centro" else obter_caixa_vila_aberto()
        if not origem or not destino:
            return JsonResponse({"ok": False, "erro": "Os caixas da Vila e do Centro precisam estar abertos."}, status=400)
        if sessao_req.ponto_caixa not in (origem.ponto_caixa, "notebook"):
            return JsonResponse({"ok": False, "erro": "Use o caixa da loja que envia o dinheiro."}, status=400)
        if sessao_req.ponto_caixa == "notebook" and sessao_req.sessao_principal_id != origem.pk:
            return JsonResponse({"ok": False, "erro": "Notebook precisa estar vinculado ao caixa de origem."}, status=400)
        # Serializa transferências simultâneas da mesma gaveta antes de conferir o saldo.
        caixas = list(type(origem).objects.select_for_update().filter(pk__in=[origem.pk, destino.pk]).order_by('pk'))
        if len(caixas) != 2 or any(c.fechado_em is not None for c in caixas):
            return JsonResponse({"ok": False, "erro": "Um dos caixas foi fechado. Confira antes de transferir."}, status=409)
        anterior = TransferenciaCaixaLojasAgro.objects.filter(chave=chave).first()
        if anterior:
            if anterior.sentido != sentido or anterior.valor != valor or anterior.quem_levou != quem:
                return JsonResponse({"ok": False, "erro": "Chave já usada para outra transferência."}, status=409)
            return JsonResponse({"ok": True, "id": anterior.pk, "ja_registrada": True, "repasse": {"valor_total": float(anterior.valor)}})
        saldo = Decimal(str(resumo_esperado_por_forma(origem).get("Dinheiro") or 0))
        if valor > saldo:
            return JsonResponse({"ok": False, "erro": f"Dinheiro insuficiente no caixa de origem (R$ {saldo})."}, status=400)
        obs = f"Transferência {sentido} · {quem}"[:500]
        saida = MovimentoCaixa.objects.create(sessao_caixa=origem, tipo=MovimentoCaixa.Tipo.RETIRADA, forma_pagamento="Dinheiro", valor=valor, observacao=obs, usuario=request.user)
        entrada = MovimentoCaixa.objects.create(sessao_caixa=destino, tipo=MovimentoCaixa.Tipo.REFORCO, forma_pagamento="Dinheiro", valor=valor, observacao=obs, usuario=request.user)
        rep = TransferenciaCaixaLojasAgro.objects.create(chave=chave, sentido=sentido, valor=valor, quem_levou=quem[:120], sessao_origem=origem, sessao_destino=destino, movimento_saida=saida, movimento_entrada=entrada)
        # Mantém os históricos existentes, sem criar movimentos adicionais.
        comuns = dict(valor_total=valor, quem_levou=quem, usuario=request.user,
                      movimento_saida=saida, movimento_entrada=entrada,
                      forma_pagamento='Dinheiro', operador=_label)
        if sentido == 'vila_centro':
            RepasseVilaCentroAgro.objects.create(**comuns, data_ref=timezone.localdate(),
                valor_cmv=valor, sessao_vila=origem, sessao_centro=destino,
                status_centro=RepasseVilaCentroAgro.StatusCentro.APLICADO)
        else:
            RepasseCentroVilaAgro.objects.create(**comuns, sessao_centro=origem,
                sessao_vila=destino, status_vila=RepasseCentroVilaAgro.StatusVila.APLICADO)
    return JsonResponse({"ok": True, "id": rep.pk, "ja_registrada": False, "valor": float(valor), "repasse": {"valor_total": float(valor)}})


def _payload(request) -> dict | None:
    try:
        raw = (request.body or b"").decode("utf-8") or "{}"
        data = json.loads(raw)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _parse_bool(v, default=False) -> bool:
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("1", "true", "sim", "yes", "on"):
        return True
    if s in ("0", "false", "nao", "não", "no", "off"):
        return False
    return default


def _parse_date(raw) -> date | None:
    s = str(raw or "").strip()
    if not s:
        return None
    try:
        return date.fromisoformat(s[:10])
    except Exception:
        return None


@login_required(login_url="/entrar/")
def repasse_vila_view(request):
    from produtos.saida_caixa_planos import listar_planos_cofre_vila

    cfg = obter_config()
    hoje = timezone.localdate()
    calc = calcular_disponivel(hoje, _skip_acumulado=True)
    hist = historico_mes(hoje.year, hoje.month)
    url_pdv = reverse("pdv_home") + "?repasse=1"
    snap = snapshot_status()
    return render(
        request,
        "produtos/repasse_vila.html",
        {
            "percentual_padrao": cfg.percentual_lucro_padrao,
            "reserva_padrao": cfg.reserva_vila,
            "fundo_troco_vila": fundo_troco_vila_config(cfg),
            "reserva_desde": reserva_vila_desde_config(cfg),
            "planos_repasse": listar_planos_repasse_config(cfg),
            "planos_cofre": listar_planos_cofre_vila(),
            "calc": calc,
            "hist": hist,
            "url_pdv_repasse": url_pdv,
            "caixa_vila_aberto": bool(obter_caixa_vila_aberto()),
            "cofrinho": snap.get("cofrinho") or {},
            "cofre_vila_elias": snap.get("cofre_vila_elias") or {},
        },
    )


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_calc(request):
    dia_raw = _parse_date(request.GET.get("data"))
    dia, err = validar_data_ref_repasse(dia_raw)
    if err or dia is None:
        return JsonResponse({"ok": False, "erro": err or "Data inválida"}, status=400)
    pct = request.GET.get("pct")
    modo = _parse_bool(request.GET.get("dia_cheio"), False)
    try:
        pct_v = Decimal(str(pct).replace(",", ".")) if pct not in (None, "") else None
    except Exception:
        pct_v = None
    if request.GET.get("reparar") == "1":
        try:
            reconstruir_deltas_acumulado(ate=dia, incluir_acumulado=False)
        except Exception:
            pass
    out = calcular_disponivel(dia, percentual_lucro=pct_v, modo_dia_cheio=modo)
    snap = snapshot_status()
    out["cofrinho"] = snap.get("cofrinho")
    out["cofre_vila_elias"] = snap.get("cofre_vila_elias")
    out["cofrinhos_status"] = snap
    out["caixa_vila"] = saldo_dinheiro_caixa_vila()
    out["fundo_troco_vila"] = float(fundo_troco_vila_config())
    out["ok"] = True
    return JsonResponse(out)


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_historico(request):
    hoje = timezone.localdate()
    try:
        ano = int(request.GET.get("ano") or hoje.year)
        mes = int(request.GET.get("mes") or hoje.month)
    except Exception:
        ano, mes = hoje.year, hoje.month
    return JsonResponse(historico_mes(ano, mes))


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_acumulado(request):
    dia_raw = _parse_date(request.GET.get("data"))
    dia, err = validar_data_ref_repasse(dia_raw or timezone.localdate())
    if err or dia is None:
        return JsonResponse({"ok": False, "erro": err or "Data inválida"}, status=400)
    return JsonResponse(listar_acumulado_detalhe(dia))


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_acumulado_ajuste(request):
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)

    pin = str(payload.get("pin") or "").strip()
    operador = str(payload.get("operador") or "").strip()
    if pin:
        ok_pin, label, err_pin = operador_label_de_pin(pin)
        if not ok_pin:
            return JsonResponse({"ok": False, "erro": err_pin or label or "PIN inválido"}, status=400)
        operador = label or operador

    try:
        valor = Decimal(str(payload.get("valor") or "").replace(",", "."))
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor inválido"}, status=400)

    dia = _parse_date(payload.get("data_ref"))
    adj, err = registrar_ajuste_acumulado(
        valor,
        observacao=str(payload.get("observacao") or ""),
        operador=operador,
        data_ref=dia,
    )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    dia_calc = _parse_date(payload.get("data_calc")) or timezone.localdate()
    return JsonResponse(
        {
            "ok": True,
            "ajuste": {
                "id": adj.pk,
                "valor": float(adj.valor),
                "observacao": adj.observacao,
            },
            "acumulado": listar_acumulado_detalhe(dia_calc),
        }
    )


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_acumulado_zerar(request):
    """Zera acumulado — dinheiro já transferido antes da ferramenta."""
    payload = _payload(request) or {}
    pin = str(payload.get("pin") or "").strip()
    operador = str(payload.get("operador") or "").strip()
    if pin:
        ok_pin, label, err_pin = operador_label_de_pin(pin)
        if not ok_pin:
            return JsonResponse({"ok": False, "erro": err_pin or label or "PIN inválido"}, status=400)
        operador = label or operador

    dia = _parse_date(payload.get("data_calc")) or timezone.localdate()
    obs = str(payload.get("observacao") or "").strip()
    adj, err = quitar_acumulado_zerar(
        dia,
        observacao=obs or "Transferido antes da ferramenta / zerado manualmente",
        operador=operador,
    )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse(
        {
            "ok": True,
            "ajuste": {"id": adj.pk, "valor": float(adj.valor)},
            "acumulado": listar_acumulado_detalhe(dia),
        }
    )


@login_required(login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def api_repasse_vila_config(request):
    if request.method == "GET":
        cfg = obter_config()
        return JsonResponse(
            {
                "ok": True,
                "percentual_lucro_padrao": float(cfg.percentual_lucro_padrao),
                "reserva_vila": float(cfg.reserva_vila),
                "fundo_troco_vila": float(fundo_troco_vila_config(cfg)),
                "reserva_vila_desde": reserva_vila_desde_config(cfg).isoformat(),
                "planos_desconto_centro": nomes_planos_desconto_centro(cfg),
                "planos": listar_planos_repasse_config(cfg),
                "atualizado_em": cfg.atualizado_em.isoformat() if cfg.atualizado_em else "",
                "atualizado_por": cfg.atualizado_por or "",
            }
        )
    payload = _payload(request) or {}
    if not payload and request.POST:
        payload = {
            "percentual_lucro_padrao": request.POST.get("percentual_lucro_padrao"),
            "reserva_vila": request.POST.get("reserva_vila"),
            "fundo_troco_vila": request.POST.get("fundo_troco_vila"),
            "operador": request.POST.get("operador"),
        }
    op = str(payload.get("operador") or "").strip()
    if getattr(request, "user", None) and request.user.is_authenticated and not op:
        op = (request.user.get_username() or "")[:120]
    cfg = obter_config()
    if "percentual_lucro_padrao" in payload and payload.get("percentual_lucro_padrao") not in (None, ""):
        try:
            pct = Decimal(str(payload.get("percentual_lucro_padrao")).replace(",", "."))
        except Exception:
            return JsonResponse({"ok": False, "erro": "Porcentagem inválida"}, status=400)
        cfg = salvar_percentual_padrao(pct, operador=op)
    if "reserva_vila" in payload:
        raw_res = payload.get("reserva_vila")
        try:
            reserva = Decimal(str(raw_res or "0").replace(",", "."))
        except Exception:
            return JsonResponse({"ok": False, "erro": "Valor da reserva diária inválido"}, status=400)
        cfg = salvar_reserva_vila(reserva, operador=op)
    if "fundo_troco_vila" in payload:
        raw_ft = payload.get("fundo_troco_vila")
        try:
            fundo = Decimal(str(raw_ft if raw_ft not in (None, "") else "500").replace(",", "."))
        except Exception:
            return JsonResponse({"ok": False, "erro": "Fundo de troco inválido"}, status=400)
        cfg = salvar_fundo_troco_vila(fundo, operador=op)
    if "planos_desconto_centro" in payload:
        raw = payload.get("planos_desconto_centro")
        if raw is None:
            nomes = []
        elif isinstance(raw, list):
            nomes = raw
        elif isinstance(raw, str):
            nomes = [x.strip() for x in raw.split(",") if x.strip()]
        else:
            return JsonResponse({"ok": False, "erro": "Lista de planos inválida"}, status=400)
        cfg = salvar_planos_desconto_centro(nomes, operador=op)
    return JsonResponse(
        {
            "ok": True,
            "percentual_lucro_padrao": float(cfg.percentual_lucro_padrao),
            "reserva_vila": float(cfg.reserva_vila),
            "fundo_troco_vila": float(fundo_troco_vila_config(cfg)),
            "reserva_vila_desde": reserva_vila_desde_config(cfg).isoformat(),
            "planos_desconto_centro": nomes_planos_desconto_centro(cfg),
            "planos": listar_planos_repasse_config(cfg),
        }
    )


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_reserva_log(request):
    try:
        lim = int(request.GET.get("limit") or 80)
    except Exception:
        lim = 80
    return JsonResponse({"ok": True, "logs": listar_log_reserva(limit=lim)})


def _operador_payload(request, payload: dict) -> tuple[str, object | None, str]:
    pin = str(payload.get("pin") or "").strip()
    operador = str(payload.get("operador") or "").strip()
    usuario = request.user if getattr(request, "user", None) and request.user.is_authenticated else None
    if pin:
        ok_pin, label, err_pin = operador_label_de_pin(pin)
        if not ok_pin:
            return "", None, err_pin or label or "PIN inválido"
        operador = label or operador
        usuario_pin = usuario_django_de_pin(pin)
        if usuario_pin is not None:
            usuario = usuario_pin
    if not operador and usuario is not None:
        operador = (usuario.get_full_name() or usuario.get_username() or "").strip()
    if not operador:
        return "", usuario, "Informe o operador."
    return operador[:120], usuario, ""


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_cofrinho(request):
    dia = _parse_date(request.GET.get("data")) or timezone.localdate()
    cofre = str(request.GET.get("cofre") or "salario").strip().lower()
    de = _parse_date(request.GET.get("de"))
    ate = _parse_date(request.GET.get("ate"))
    try:
        limit = int(request.GET.get("limit") or 90)
    except Exception:
        limit = 90
    return JsonResponse(
        resumo_cofrinho_vila(
            dia,
            cofre=cofre,
            de=de,
            ate=ate,
            limit=limit,
            skip_obrigacao=bool(de or ate),
        )
    )


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_envios(request):
    de = _parse_date(request.GET.get("de"))
    ate = _parse_date(request.GET.get("ate"))
    try:
        limit = int(request.GET.get("limit") or 200)
    except Exception:
        limit = 200
    return JsonResponse(listar_envios_periodo(de, ate, limit=limit))


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_cofrinho_separar(request):
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    operador, usuario, err_op = _operador_payload(request, payload)
    if err_op:
        return JsonResponse({"ok": False, "erro": err_op}, status=400)
    dia, err_dia = validar_data_ref_repasse(_parse_date(payload.get("data_ref")))
    if err_dia or dia is None:
        return JsonResponse({"ok": False, "erro": err_dia or "Data inválida"}, status=400)
    cofre = str(payload.get("cofre") or "salario").strip().lower()
    sessao_req = obter_sessao_caixa_aberta_request(request)
    sessao_vila = obter_caixa_vila_aberto()
    if not sessao_req or getattr(sessao_req, "ponto_caixa", "") not in ("vila", "notebook"):
        return JsonResponse({"ok": False, "erro": "Abra o caixa da Vila neste computador."}, status=400)
    mov, criado, err = separar_reserva_diaria(
        dia,
        origem="lancamento_separado",
        operador=operador,
        usuario=usuario,
        sessao_caixa=sessao_vila,
        observacao=str(payload.get("observacao") or "Separação isolada para o cofrinho"),
        cofre=cofre,
    )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({
        "ok": True,
        "criado": criado,
        "movimento_id": mov.pk if mov else None,
        "cofrinho": snapshot_status().get("cofrinho"),
        "cofre_vila_elias": snapshot_status().get("cofre_vila_elias"),
    })


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_cofrinho_movimento(request):
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    operador, usuario, err_op = _operador_payload(request, payload)
    if err_op:
        return JsonResponse({"ok": False, "erro": err_op}, status=400)
    tipo = str(payload.get("tipo") or "").strip()
    if tipo not in ("retirada", "ajuste", "saldo_inicial"):
        return JsonResponse({"ok": False, "erro": "Tipo inválido"}, status=400)
    cofre = str(payload.get("cofre") or "salario").strip().lower()
    try:
        valor = Decimal(str(payload.get("valor") or "").replace(",", "."))
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor inválido"}, status=400)
    chave = str(payload.get("idempotencia_chave") or "").strip()
    if not chave:
        return JsonResponse({"ok": False, "erro": "Chave de segurança da operação ausente."}, status=400)
    if tipo == "saldo_inicial":
        mov, criado, err = registrar_saldo_inicial_cofrinho(
            valor=valor,
            observacao=str(payload.get("observacao") or ""),
            operador=operador,
            usuario=usuario,
            idempotencia_chave=chave,
            cofre=cofre,
        )
    else:
        mov, criado, err = registrar_uso_ou_ajuste_cofrinho(
            tipo=tipo,
            valor=valor,
            observacao=str(payload.get("observacao") or ""),
            operador=operador,
            usuario=usuario,
            data_ref=_parse_date(payload.get("data_ref")),
            idempotencia_chave=chave,
            cofre=cofre,
            plano_id=str(payload.get("plano_id") or "").strip(),
            plano_nome=str(payload.get("plano_nome") or payload.get("plano_conta") or "").strip(),
        )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    aviso = ""
    if mov and isinstance(getattr(mov, "detalhe", None), dict):
        aviso = str((mov.detalhe or {}).get("aviso") or "")
    return JsonResponse({
        "ok": True,
        "criado": criado,
        "movimento_id": mov.pk if mov else None,
        "aviso": aviso,
        "cofrinho": snapshot_status().get("cofrinho"),
        "cofre_vila_elias": snapshot_status().get("cofre_vila_elias"),
    })


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_cofrinho_estornar(request):
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    operador, usuario, err_op = _operador_payload(request, payload)
    if err_op:
        return JsonResponse({"ok": False, "erro": err_op}, status=400)
    try:
        movimento_id = int(payload.get("movimento_id") or 0)
    except Exception:
        movimento_id = 0
    mov, criado, err = estornar_movimento_cofrinho(
        movimento_id,
        observacao=str(payload.get("observacao") or ""),
        operador=operador,
        usuario=usuario,
    )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    cofre = getattr(mov, "cofre", None) if mov else "salario"
    aviso = ""
    if mov and isinstance(getattr(mov, "detalhe", None), dict):
        aviso = str((mov.detalhe or {}).get("aviso") or "")
    return JsonResponse({
        "ok": True,
        "criado": criado,
        "movimento_id": mov.pk if mov else None,
        "aviso": aviso,
        "cofrinho": snapshot_status().get("cofrinho"),
        "cofre_vila_elias": snapshot_status().get("cofre_vila_elias"),
    })


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_meta(request):
    from rh.models import Funcionario

    leve = request.GET.get("somente_transferencia") == "1"
    cfg = None if leve else obter_config()
    caixa = obter_sessao_caixa_aberta_request(request)
    vila = obter_caixa_vila_aberto()
    caixa_centro = saldo_dinheiro_caixa_centro()
    funcionarios = []
    qs = Funcionario.objects.filter(ativo=True).order_by("nome_cache", "id")[:200]
    for f in qs:
        nome = (getattr(f, "nome_exibicao", None) or getattr(f, "nome_cache", None) or "").strip()
        if not nome:
            continue
        ap = (getattr(f, "apelido_interno", None) or "").strip()
        label = f"{nome} ({ap})" if ap else nome
        funcionarios.append({"id": f.pk, "nome": label})
    if leve:
        return JsonResponse({"ok": True, "funcionarios": funcionarios, "caixa_vila": saldo_dinheiro_caixa_vila(), "caixa_centro": caixa_centro, "caixa_vila_aberto": bool(vila)})
    sem_calculo = request.GET.get("sem_calculo") == "1"
    calc = None if sem_calculo else calcular_disponivel(timezone.localdate(), _skip_acumulado=True)
    from produtos.caixa_util import FORMAS_PAGAMENTO_CAIXA

    formas = [f for f in FORMAS_PAGAMENTO_CAIXA if f not in ("Fiado", "Vale crédito", "Cashback")]
    return JsonResponse(
        {
            "ok": True,
            "caixa_aberto": bool(caixa),
            "caixa_vila_aberto": bool(vila),
            "caixa_vila": saldo_dinheiro_caixa_vila(),
            "caixa_centro": caixa_centro,
            "gaveta_centro_aberta": bool(caixa_centro.get("aberto")),
            "percentual_padrao": float(cfg.percentual_lucro_padrao),
            "reserva_vila": float(cfg.reserva_vila),
            "fundo_troco_vila": float(fundo_troco_vila_config(cfg)),
            "reserva_vila_desde": reserva_vila_desde_config(cfg).isoformat(),
            "funcionarios": funcionarios,
            "formas_pagamento": formas,
            "calc": calc,
            "cofrinho": None if sem_calculo else snapshot_status().get("cofrinho"),
            "cofre_vila_elias": None if sem_calculo else snapshot_status().get("cofre_vila_elias"),
            "url_tela": reverse("repasse_vila"),
        }
    )


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_confirmar(request):
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)

    pin = str(payload.get("pin") or "").strip()
    operador = str(payload.get("operador") or "").strip()
    if pin:
        ok_pin, label, err_pin = operador_label_de_pin(pin)
        if not ok_pin:
            return JsonResponse({"ok": False, "erro": err_pin or label or "PIN inválido"}, status=400)
        operador = label or operador
        user_dj = usuario_django_de_pin(pin)
        if user_dj is not None:
            request.user = user_dj  # type: ignore[attr-defined]

    quem = str(payload.get("quem_levou") or "").strip()
    try:
        pct = payload.get("percentual_lucro")
        pct_v = Decimal(str(pct).replace(",", ".")) if pct not in (None, "") else None
    except Exception:
        pct_v = None
    try:
        vm_raw = payload.get("valor_manual")
        vm = Decimal(str(vm_raw).replace(",", ".")) if vm_raw not in (None, "") else None
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor manual inválido"}, status=400)
    try:
        v_sal_raw = payload.get("valor_cofre_salario")
        v_sal = (
            Decimal(str(v_sal_raw).replace(",", "."))
            if v_sal_raw not in (None, "")
            else None
        )
        v_ve_raw = payload.get("valor_cofre_vila_elias")
        v_ve = (
            Decimal(str(v_ve_raw).replace(",", "."))
            if v_ve_raw not in (None, "")
            else None
        )
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor dos cofres inválido"}, status=400)

    dia = _parse_date(payload.get("data_ref"))
    forcar_manual = _parse_bool(payload.get("forcar_manual_zerado"), False)
    if forcar_manual and not pin:
        return JsonResponse(
            {"ok": False, "erro": "Digite o PIN de novo para forçar o valor manual."},
            status=400,
        )
    separar = _parse_bool(payload.get("separar_reserva"), False)
    if v_sal is not None or v_ve is not None:
        separar = True
    rep, err = confirmar_repasse(
        request=request,
        quem_levou=quem,
        percentual_lucro=pct_v,
        incluir_cmv=_parse_bool(payload.get("incluir_cmv"), True),
        incluir_lucro=_parse_bool(payload.get("incluir_lucro"), True),
        incluir_fiado=_parse_bool(payload.get("incluir_fiado"), True),
        modo_dia_cheio=_parse_bool(payload.get("modo_dia_cheio"), False),
        valor_manual=vm,
        forma_pagamento=str(payload.get("forma_pagamento") or "Dinheiro"),
        operador=operador,
        data_ref=dia,
        incluir_acumulado=_parse_bool(payload.get("incluir_acumulado"), False),
        separar_reserva=separar,
        forcar_manual_zerado=forcar_manual,
        valor_cofre_salario=v_sal,
        valor_cofre_vila_elias=v_ve,
    )
    if err:
        if err.startswith("PRECISA_FORCAR_MANUAL::"):
            return JsonResponse(
                {
                    "ok": False,
                    "precisa_forcar_manual": True,
                    "erro": err.split("::", 1)[1],
                    "valor_manual": float(vm) if vm is not None else None,
                },
                status=409,
            )
        return JsonResponse({"ok": False, "erro": err}, status=400)
    dia_out = dia or timezone.localdate()
    if rep is None:
        return JsonResponse({
            "ok": True,
            "somente_cofres": True,
            "repasse": None,
            "cofrinho": snapshot_status().get("cofrinho"),
            "cofre_vila_elias": snapshot_status().get("cofre_vila_elias"),
        })
    return JsonResponse({
        "ok": True,
        "repasse": serializar_repasse(rep),
        "cofrinho": snapshot_status().get("cofrinho"),
        "cofre_vila_elias": snapshot_status().get("cofre_vila_elias"),
    })


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_centro_vila_confirmar(request):
    """Transferência manual Centro → Vila (não altera acumulado do repasse diário)."""
    payload = _payload(request)
    if payload is None:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)

    pin = str(payload.get("pin") or "").strip()
    operador = str(payload.get("operador") or "").strip()
    if pin:
        ok_pin, label, err_pin = operador_label_de_pin(pin)
        if not ok_pin:
            return JsonResponse({"ok": False, "erro": err_pin or label or "PIN inválido"}, status=400)
        operador = label or operador
        user_dj = usuario_django_de_pin(pin)
        if user_dj is not None:
            request.user = user_dj  # type: ignore[attr-defined]

    quem = str(payload.get("quem_levou") or "").strip()
    try:
        v_raw = payload.get("valor")
        valor = Decimal(str(v_raw).replace(",", ".")) if v_raw not in (None, "") else None
    except Exception:
        return JsonResponse({"ok": False, "erro": "Valor inválido"}, status=400)
    if valor is None:
        return JsonResponse({"ok": False, "erro": "Informe o valor."}, status=400)

    rep, err = confirmar_repasse_centro_vila(
        request=request,
        quem_levou=quem,
        valor=valor,
        forma_pagamento=str(payload.get("forma_pagamento") or "Dinheiro"),
        operador=operador,
    )
    if err:
        return JsonResponse({"ok": False, "erro": err}, status=400)
    return JsonResponse({
        "ok": True,
        "repasse": serializar_repasse_centro_vila(rep),
        "pendente_vila": rep.status_vila == RepasseCentroVilaAgro.StatusVila.PENDENTE,
        "caixa_centro": saldo_dinheiro_caixa_centro(),
        "caixa_vila": saldo_dinheiro_caixa_vila(),
    })


@login_required(login_url="/entrar/")
@require_GET
def api_repasse_vila_cofrinhos_status(request):
    return JsonResponse(snapshot_status())


@login_required(login_url="/entrar/")
@require_POST
def api_repasse_vila_cofrinhos_atualizar(request):
    return JsonResponse(solicitar_atualizacao())

