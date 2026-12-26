"""Prepara a troca do ID quebrado pelo ID ERP. Não apaga venda.

Padrão: só lista. Gravar exige --aplicar e não roda no banco da loja.
"""
from __future__ import annotations

from django.apps import apps
from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction

from produtos.cadastro_planilha_util import _id_produto_planilha_valido
from produtos.models import Produto, ProdutoGestaoOverlayAgro


CAMPOS_ID = ("produto_externo_id", "produto_id_externo")


def _banco_parece_loja() -> bool:
    cfg = connection.settings_dict
    host = str(cfg.get("HOST") or "").lower()
    nome = str(cfg.get("NAME") or "").lower()
    return "render.com" in host or nome in {"agro_db", "agro-db"}


def _candidatos():
    for p in Produto.objects.exclude(erp_produto_id="").order_by("pk"):
        atual = str(p.produto_externo_id or "").strip()
        erp = str(p.erp_produto_id or "").strip()[:64]
        if not atual or not erp or _id_produto_planilha_valido(atual):
            continue
        if not _id_produto_planilha_valido(erp):
            continue
        yield p, atual[:64], erp


class Command(BaseCommand):
    help = (
        "Lista cadastros cujo ID ficou com o texto do ERP. "
        "Sem --aplicar não grava. Não usar no banco da loja."
    )

    def add_arguments(self, parser):
        parser.add_argument("--aplicar", action="store_true", help="Grava a troca. Sem isso, só lista.")
        parser.add_argument("--pid", default="", help="Só este ID atual ou ID ERP.")

    def handle(self, *args, **options):
        aplicar = bool(options.get("aplicar"))
        filtro = str(options.get("pid") or "").strip()[:64]
        if aplicar and _banco_parece_loja():
            raise CommandError("Recusado: este comando não grava no banco da loja.")

        prontos = 0
        pulados = 0
        for p, atual, erp in _candidatos():
            if filtro and filtro not in {atual, erp, str(p.codigo_nfe or "")}:
                continue
            motivo = self._bloqueio(p, atual, erp)
            if motivo:
                pulados += 1
                self.stdout.write(f"PULA {p.codigo_nfe or p.pk}: {motivo}")
                continue
            prontos += 1
            if not aplicar:
                self.stdout.write(f"FARÍA {p.codigo_nfe or p.pk}: chave antiga -> {erp}")
                continue
            self._aplicar(p, atual, erp)
            self.stdout.write(f"OK {p.codigo_nfe or p.pk}: chave antiga -> {erp}")

        modo = "aplicado" if aplicar else "só lista"
        self.stdout.write(f"{modo}: {prontos} prontos, {pulados} pulados. Venda não é apagada.")

    def _bloqueio(self, p, atual: str, erp: str) -> str:
        outro = Produto.objects.filter(produto_externo_id=erp).exclude(pk=p.pk).exists()
        if outro:
            return "já existe outra ficha com o ID ERP"
        if Produto.objects.filter(erp_produto_id=erp).exclude(pk=p.pk).exists():
            return "ID ERP repetido em outra ficha"
        ov_erp = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=erp).first()
        ov_atual = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=atual).first()
        if ov_erp and ov_atual and ov_erp.pk != ov_atual.pk:
            return "há dois overlays; juntar antes, sem apagar foto"
        return ""

    def _aplicar(self, p, atual: str, erp: str) -> None:
        with transaction.atomic():
            for model in apps.get_models():
                nomes = {f.name for f in model._meta.fields}
                for campo in CAMPOS_ID:
                    if campo not in nomes:
                        continue
                    if model is Produto or model is ProdutoGestaoOverlayAgro:
                        continue
                    qs = model.objects.filter(**{campo: atual})
                    if not qs.exists():
                        continue
                    if any(getattr(f, "unique", False) and f.name == campo for f in model._meta.fields):
                        if model.objects.filter(**{campo: erp}).exists():
                            raise CommandError(
                                f"{model._meta.label} já tem o ID {erp}; parei sem apagar."
                            )
                    qs.update(**{campo: erp})
            ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=atual).update(
                produto_externo_id=erp
            )
            Produto.objects.filter(pk=p.pk, produto_externo_id=atual).update(
                produto_externo_id=erp
            )
            self._trocar_embalagens(atual, erp)

    def _trocar_embalagens(self, atual: str, erp: str) -> None:
        ovs = ProdutoGestaoOverlayAgro.objects.filter(
            cadastro_extras__delivery__has_key="embalagens"
        ).only("pk", "cadastro_extras")
        for ov in ovs:
            ex = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else None
            if not ex:
                continue
            delivery = ex.get("delivery")
            if not isinstance(delivery, dict) or not isinstance(delivery.get("embalagens"), list):
                continue
            mudou = False
            novas = []
            for item in delivery["embalagens"]:
                if isinstance(item, dict) and str(item.get("produto_id") or "") == atual:
                    item = dict(item)
                    item["produto_id"] = erp
                    mudou = True
                novas.append(item)
            if mudou:
                delivery = dict(delivery)
                delivery["embalagens"] = novas
                ex = dict(ex)
                ex["delivery"] = delivery
                ov.cadastro_extras = ex
                ov.save(update_fields=["cadastro_extras", "atualizado_em"])
