"""Junta no cadastro o saldo que 18 produtos de id quebrado têm em duas chaves.

    python manage.py juntar_saldo_duas_chaves conferir --arquivo /tmp/juncao.json
    python manage.py juntar_saldo_duas_chaves aplicar  --arquivo /tmp/juncao.json
    python manage.py juntar_saldo_duas_chaves desfazer

Só cria ajustes novos; não apaga nem altera linha existente. Aplicar e desfazer exigem
AGRO_LOJA_FRASE e AGRO_LOJA_SENHA na mesma chamada.

O que a outra chave andou antes da última contagem do cadastro já está dentro do número
contado, por isso só entra o movimento posterior a ela.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from decimal import Decimal

from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction

from estoque.models import AjusteRapidoEstoque, OrigemAjusteEstoque
from produtos.estoque_agro_util import agro_estoque_ledger_ativo
from produtos.models import Produto

GMS = (
    "GM0110-10 GM6042 GM6044 GM6057 GM6058 GM6060 GM6065 GM6066 GM6068 "
    "GM6071 GM6072 GM6074 GM6075 GM6076 GM6084 GM6090 GM6091 GM6100"
).split()
SENHA_SHA256 = "524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
FEITA = "JUNCAO-SALDO-2912"
DESFEITA = "DESFEITA-JUNCAO-SALDO-2912"
ABSOLUTOS = (OrigemAjusteEstoque.AJUSTE_PIN, OrigemAjusteEstoque.CONTAGEM_CICLICA)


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
    plano = []
    for gm in GMS:
        achados = list(
            Produto.objects.filter(
                codigo_nfe=gm, ativo=True, cadastro_inativo=False,
                produto_externo_id__contains="PRODUTO ALTERADO",
            ).exclude(erp_produto_id="").exclude(erp_produto_id=None)
        )
        if len(achados) != 1:
            raise CommandError(f"{gm}: esperava 1 cadastro, achei {len(achados)}. Nada foi feito.")
        p = achados[0]
        cad, outra = p.produto_externo_id[:100], str(p.erp_produto_id)
        for dep in ("centro", "vila"):
            a, b = _linhas(cad, dep).first(), _linhas(outra, dep).first()
            contagem = _linhas(cad, dep).filter(origem__in=ABSOLUTOS).first()
            ja_contado = (
                _saldo(_linhas(outra, dep).filter(criado_em__lte=contagem.criado_em).first())
                if contagem
                else Decimal("0")
            )
            soma = _saldo(b) - ja_contado if _saldo(b) else Decimal("0")
            plano.append({
                "gm": gm, "nome": p.nome, "loja": dep, "cadastro": cad, "outra": outra,
                "linha_cadastro": a.pk if a else None, "linha_outra": b.pk if b else None,
                "saldo_cadastro": str(_saldo(a)), "saldo_outra": str(_saldo(b)),
                "soma": str(soma), "depois": str(_saldo(a) + soma),
            })
    return plano


def _gravar(chave, dep, delta, modelo, marca):
    ultimo = _linhas(chave, dep).first()
    AjusteRapidoEstoque.objects.create(
        empresa=modelo.empresa, loja=modelo.loja, produto_externo_id=chave, deposito=dep,
        codigo_interno=modelo.codigo_interno, nome_produto=modelo.nome_produto,
        saldo_erp_referencia=ultimo.saldo_erp_referencia if ultimo else 0,
        saldo_informado=_saldo(ultimo) + delta,
        origem=OrigemAjusteEstoque.OUTRO,
        observacao=f"{marca} delta={delta}",
    )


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
        senha = os.environ.get("AGRO_LOJA_SENHA", "")
        frase = os.environ.get("AGRO_LOJA_FRASE", "")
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
