"""Junta no cadastro o saldo que os produtos de id quebrado têm em duas chaves.

    python manage.py juntar_saldo_duas_chaves conferir --arquivo /tmp/juncao.json
    python manage.py juntar_saldo_duas_chaves aplicar  --arquivo /tmp/juncao.json
    python manage.py juntar_saldo_duas_chaves desfazer

Só cria ajustes novos; não apaga nem altera linha existente. Aplicar e desfazer pedem a
frase e a senha (ou leem AGRO_LOJA_FRASE e AGRO_LOJA_SENHA).

A conta é a mesma que as telas usam: ``saldos_em_duas_chaves``. O que a outra chave andou
antes da última contagem do cadastro já está dentro do número contado e não soma de novo.
"""
from __future__ import annotations

import getpass
import hashlib
import json
import os
import re
from decimal import Decimal

from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction

from estoque.models import AjusteRapidoEstoque, OrigemAjusteEstoque
from produtos.estoque_agro_util import agro_estoque_ledger_ativo
from produtos.estoque_saldo_agro_util import saldos_em_duas_chaves
from produtos.models import Produto

GMS = (
    "GM0110-10 GM6042 GM6044 GM6057 GM6058 GM6060 GM6065 GM6066 GM6068 "
    "GM6071 GM6072 GM6074 GM6075 GM6076 GM6084 GM6090 GM6091 GM6100"
).split()
SENHA_SHA256 = "524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
FEITA = "JUNCAO-SALDO-2912"
DESFEITA = "DESFEITA-JUNCAO-SALDO-2912"


def _linhas(chave, dep):
    return AjusteRapidoEstoque.objects.filter(produto_externo_id=chave, deposito=dep).order_by(
        "-criado_em", "-id"
    )


def _saldo(linha):
    return linha.saldo_informado if linha else Decimal("0")


def _aplicada():
    ultima = (
        AjusteRapidoEstoque.objects.filter(observacao__contains=FEITA).order_by("-id").first()
    )
    return bool(ultima and ultima.observacao.startswith(FEITA))


def montar_plano():
    donos, estado, _ = saldos_em_duas_chaves()
    fichas = {
        p.produto_externo_id: p
        for p in Produto.objects.filter(produto_externo_id__in=donos.values())
    }
    plano = []
    for outra, cad in donos.items():
        p = fichas[cad]
        gm = p.codigo_nfe
        partes = {dep: estado.get((cad, dep)) for dep in ("centro", "vila")}
        if gm not in GMS and not any(s and s["saldo_outra"] for s in partes.values()):
            continue
        for dep, s in partes.items():
            a, b = (s["linha"], s["linha_outra"]) if s else (None, None)
            plano.append({
                "gm": gm, "nome": p.nome, "loja": dep, "cadastro": cad, "outra": outra,
                "linha_cadastro": a.pk if a else None, "linha_outra": b.pk if b else None,
                "saldo_cadastro": str(s["saldo"] if s else 0),
                "saldo_outra": str(s["saldo_outra"] if s else 0),
                "soma": str(s["falta"] if s else 0),
                "depois": str(s["saldo"] + s["falta"] if s else 0),
            })
    faltam = set(GMS) - {i["gm"] for i in plano}
    if faltam or len(plano) != 2 * len({i["gm"] for i in plano}):
        raise CommandError(f"Os 18 esperados não bateram (faltam: {sorted(faltam)}). Nada foi feito.")
    return sorted(plano, key=lambda i: (i["gm"], i["loja"]))


def _gravar(chave, dep, delta, modelo, marca):
    ultimo = _linhas(chave, dep).first()
    ref = ultimo.saldo_erp_referencia if ultimo else Decimal("0")
    saldo = _saldo(ultimo) + delta
    # bulk_create não passa pelo save(), que levaria a linha da outra chave para o cadastro.
    AjusteRapidoEstoque.objects.bulk_create([AjusteRapidoEstoque(
        empresa=modelo.empresa, loja=modelo.loja, produto_externo_id=chave, deposito=dep,
        codigo_interno=modelo.codigo_interno, nome_produto=modelo.nome_produto,
        saldo_erp_referencia=ref, saldo_informado=saldo, diferenca_saldo=saldo - ref,
        origem=OrigemAjusteEstoque.OUTRO,
        observacao=f"{marca} delta={delta}",
    )])


class Command(BaseCommand):
    help = "Junta no cadastro o saldo de 18 produtos com duas chaves (conferir, aplicar, desfazer)."

    def add_arguments(self, parser):
        parser.add_argument("modo", choices=("conferir", "aplicar", "desfazer"))
        parser.add_argument("--arquivo", default="")

    def handle(self, *args, **o):
        if not agro_estoque_ledger_ativo():
            raise CommandError("Só roda com o estoque no modo da loja (ledger).")
        modo, arquivo = o["modo"], o["arquivo"]
        if modo != "desfazer" and not arquivo:
            raise CommandError("Informe --arquivo.")
        if modo == "conferir":
            return self._conferir(arquivo)
        self._autorizar()
        with transaction.atomic():
            if connection.vendor == "postgresql":
                with connection.cursor() as c:
                    c.execute("SET LOCAL lock_timeout = '5s'")
                    c.execute(
                        "LOCK TABLE estoque_ajusterapidoestoque IN SHARE ROW EXCLUSIVE MODE"
                    )
            if modo == "aplicar":
                self._aplicar(arquivo)
            else:
                self._desfazer()
        from produtos.views import _invalidar_caches_apos_ajuste_pin

        _invalidar_caches_apos_ajuste_pin()

    def _autorizar(self):
        frase, senha = os.environ.get("AGRO_LOJA_FRASE"), os.environ.get("AGRO_LOJA_SENHA")
        if frase is None:
            frase = input("Frase: ")
        if senha is None:
            senha = getpass.getpass("Senha (não aparece ao digitar): ")
        if hashlib.sha256(senha.encode()).hexdigest() != SENHA_SHA256:
            raise CommandError("Senha ausente ou diferente. Nada foi feito.")
        if not re.search(r"pode.*(juntar|desfazer)", frase, re.I):
            raise CommandError("Falta a frase (pode juntar / pode desfazer). Nada foi feito.")

    def _conferir(self, arquivo):
        if _aplicada():
            raise CommandError("A junção já foi aplicada.")
        plano = montar_plano()
        with open(arquivo, "w", encoding="utf-8") as f:
            json.dump(plano, f, ensure_ascii=False, indent=1)
        self.stdout.write("GM | loja | cadastro | outra chave | depois")
        for i in plano:
            self.stdout.write(
                f"{i['gm']} | {i['loja']} | {i['saldo_cadastro']} | {i['saldo_outra']} | {i['depois']}"
            )
        gms = {i["gm"] for i in plano}
        self.stdout.write(f"Produtos: {len(gms)}. Fora dos 18 esperados: {sorted(gms - set(GMS)) or 'nenhum'}")
        self.stdout.write(f"Nada foi gravado. Antes salvo em {arquivo}")

    def _aplicar(self, arquivo):
        if _aplicada():
            raise CommandError("A junção já foi aplicada. Não soma de novo.")
        with open(arquivo, encoding="utf-8") as f:
            conferido = json.load(f)
        plano = montar_plano()
        if plano != conferido:
            raise CommandError("O saldo mudou depois do conferir. Confira de novo. Nada foi feito.")
        for i in plano:
            if not Decimal(i["saldo_outra"]):
                continue
            modelo = AjusteRapidoEstoque.objects.get(pk=i["linha_cadastro"] or i["linha_outra"])
            if Decimal(i["soma"]):
                _gravar(i["cadastro"], i["loja"], Decimal(i["soma"]), modelo, FEITA)
            _gravar(i["outra"], i["loja"], -Decimal(i["saldo_outra"]), modelo, FEITA)
        self.stdout.write("Junção aplicada.")

    def _desfazer(self):
        if not _aplicada():
            raise CommandError("Não há junção aplicada para desfazer.")
        volta = (
            AjusteRapidoEstoque.objects.filter(observacao__startswith=DESFEITA)
            .order_by("-id").values_list("id", flat=True).first() or 0
        )
        for linha in AjusteRapidoEstoque.objects.filter(
            observacao__startswith=FEITA, id__gt=volta
        ).order_by("id"):
            delta = Decimal(linha.observacao.rsplit("delta=", 1)[1])
            _gravar(linha.produto_externo_id, linha.deposito, -delta, linha, DESFEITA)
        self.stdout.write("Junção desfeita. Vendas feitas no meio foram mantidas.")
