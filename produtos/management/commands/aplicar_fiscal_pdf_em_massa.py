"""CSOSN / CFOP / origem em lote pelo PDF contador — depois do import NCM.

  python manage.py aplicar_fiscal_pdf_em_massa
  python manage.py aplicar_fiscal_pdf_em_massa --aplicar --lote meu-lote-20261215
  python manage.py aplicar_fiscal_pdf_em_massa --pid <id_interno> --aplicar
"""
from __future__ import annotations

import csv
import io
from datetime import datetime
from zoneinfo import ZoneInfo

from django.core.management.base import BaseCommand

from produtos.fiscal_pdf_contador_regras import listar_regras_resumo
from produtos.fiscal_pdf_em_massa_util import (
    aplicar_julgamento_em_produto,
    carregar_produtos_com_overlay,
    previa_fiscal_pdf_em_massa,
)


class Command(BaseCommand):
    help = (
        "Prévia ou aplica CSOSN/CFOP/origem conforme PDF contador (NCM já na ficha). "
        "Não importa NCM — rode após o lote NCM."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--aplicar",
            action="store_true",
            help="Grava no cadastro_extras.fiscal. Sem isto, só prévia.",
        )
        parser.add_argument(
            "--lote",
            type=str,
            default="",
            help="Identificador do lote (histórico). Padrão: fiscal-pdf-AAAAMMDD-HHMM.",
        )
        parser.add_argument("--pid", type=str, default="", help="Só um produto_externo_id.")
        parser.add_argument("--limit", type=int, default=0, help="Máximo de produtos (0 = todos).")
        parser.add_argument(
            "--sem-exigir-ncm-aprovado",
            action="store_true",
            help="Aplica mesmo sem ncm_comprovacao / ncm_aprovado (padrão: exige aprovado).",
        )
        parser.add_argument(
            "--forcar",
            action="store_true",
            help="Sobrescreve CSOSN/CFOP/origem existentes.",
        )
        parser.add_argument(
            "--incluir-legado",
            action="store_true",
            help="Inclui produtos ainda no NCM genérico 23099020.",
        )
        parser.add_argument(
            "--ambiguo",
            choices=("conservador", "st"),
            default="conservador",
            help="CSOSN quando PDF diz 500 ou 102: conservador=102 (padrão); st=500.",
        )
        parser.add_argument(
            "--csv",
            type=str,
            default="",
            help="Grava prévia em arquivo CSV (caminho local).",
        )
        parser.add_argument(
            "--listar-regras",
            action="store_true",
            help="Mostra tabela de prefixos NCM → CSOSN e encerra.",
        )

    def handle(self, *args, **options):
        if options.get("listar_regras"):
            for row in listar_regras_resumo():
                self.stdout.write(
                    f"{row['prefixo_ncm']}\t{row['csosn']}\t{row['familia']}\tambiguo={row['ambiguo']}"
                )
            return

        aplicar = bool(options["aplicar"])
        exigir = not bool(options["sem_exigir_ncm_aprovado"])
        somente_vazio = not bool(options["forcar"])
        forcar = bool(options["forcar"])
        ambiguo = str(options["ambiguo"] or "conservador")
        incluir_legado = bool(options["incluir_legado"])
        pid = str(options.get("pid") or "").strip()
        limit = int(options.get("limit") or 0)

        sp = ZoneInfo("America/Sao_Paulo")
        lote = str(options.get("lote") or "").strip()
        if not lote:
            lote = datetime.now(sp).strftime("fiscal-pdf-%Y%m%d-%H%M")

        pares = carregar_produtos_com_overlay(pid=pid, limit=limit)
        if not pares:
            self.stderr.write("Nenhum produto.")
            return

        kwargs = dict(
            exigir_ncm_aprovado=exigir,
            incluir_legado=incluir_legado,
            somente_vazio=somente_vazio,
            forcar=forcar,
            ambiguo_modo=ambiguo,
        )
        julgamentos = previa_fiscal_pdf_em_massa(pares, **kwargs)

        contagem = {"aplicar": 0, "pular": 0, "igual": 0}
        ambiguos = 0
        st500 = 0
        isento900 = 0
        for j in julgamentos:
            ac = j.get("acao") or "pular"
            contagem[ac] = contagem.get(ac, 0) + 1
            reg = j.get("regra") or {}
            if reg.get("ambiguo"):
                ambiguos += 1
            cs = str(reg.get("csosn") or "")
            if cs == "500":
                st500 += 1
            elif cs == "900":
                isento900 += 1

        if options.get("csv"):
            self._gravar_csv(str(options["csv"]), julgamentos)

        modo = "APLICAR" if aplicar else "PRÉVIA"
        self.stdout.write(
            self.style.NOTICE(
                f"{modo} · lote={lote} · produtos={len(julgamentos)} · "
                f"aplicar={contagem.get('aplicar', 0)} · igual={contagem.get('igual', 0)} · "
                f"pular={contagem.get('pular', 0)} · CSOSN900={isento900} · CSOSN500={st500} · "
                f"ambiguidades={ambiguos} · exigir_ncm_aprovado={exigir}"
            )
        )

        if not aplicar:
            for j in julgamentos[:40]:
                if j.get("acao") == "aplicar":
                    reg = j.get("regra") or {}
                    mud = j.get("mudar") or {}
                    self.stdout.write(
                        f"  {j.get('id_interno')} · NCM {j.get('ncm')} · "
                        f"{reg.get('familia')} · CSOSN→{mud.get('csosn', '—')} "
                        f"{'[ambiguo]' if reg.get('ambiguo') else ''}"
                    )
            if contagem.get("aplicar", 0) > 40:
                self.stdout.write(f"  … +{contagem['aplicar'] - 40} linhas (use --csv)")
            self.stdout.write(self.style.WARNING("Sem --aplicar: nada foi gravado."))
            return

        gravados = 0
        erros: list[str] = []
        mapa = {p.produto_externo_id: (p, ov) for p, ov in pares}
        for j in julgamentos:
            if j.get("acao") != "aplicar":
                continue
            pid_j = j.get("id_interno")
            par = mapa.get(pid_j)
            if not par:
                continue
            p, ov = par
            ok, msg = aplicar_julgamento_em_produto(p, ov, j, lote=lote)
            if ok:
                gravados += 1
            else:
                erros.append(f"{pid_j}: {msg}")

        self.stdout.write(self.style.SUCCESS(f"Gravados: {gravados}"))
        if erros:
            self.stderr.write(self.style.ERROR(f"Erros: {len(erros)}"))
            for ln in erros[:20]:
                self.stderr.write(ln)

    def _gravar_csv(self, path: str, julgamentos: list) -> None:
        cols = [
            "id_interno",
            "nome",
            "ncm",
            "acao",
            "motivo",
            "csosn_atual",
            "cfop_atual",
            "origem_atual",
            "csosn_novo",
            "cfop_novo",
            "origem_novo",
            "familia",
            "regra_id",
            "ambiguo",
        ]
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        for j in julgamentos:
            reg = j.get("regra") or {}
            dep = j.get("depois") or {}
            mud = j.get("mudar") or {}
            w.writerow(
                {
                    "id_interno": j.get("id_interno"),
                    "nome": j.get("nome"),
                    "ncm": j.get("ncm"),
                    "acao": j.get("acao"),
                    "motivo": j.get("motivo"),
                    "csosn_atual": j.get("csosn_atual"),
                    "cfop_atual": j.get("cfop_atual"),
                    "origem_atual": j.get("origem_atual"),
                    "csosn_novo": mud.get("csosn") or dep.get("csosn") or reg.get("csosn"),
                    "cfop_novo": mud.get("cfop") or dep.get("cfop") or reg.get("cfop"),
                    "origem_novo": mud.get("origem") or dep.get("origem") or reg.get("origem"),
                    "familia": reg.get("familia"),
                    "regra_id": reg.get("regra_id"),
                    "ambiguo": "1" if reg.get("ambiguo") else "0",
                }
            )
        with open(path, "w", encoding="utf-8", newline="") as fh:
            fh.write(buf.getvalue())
        self.stdout.write(f"CSV: {path}")