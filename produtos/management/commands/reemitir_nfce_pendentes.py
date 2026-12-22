"""Planeja ou executa uma recuperação fiscal previamente aprovada."""
import hashlib
import json
import re
from collections import Counter
from datetime import date, datetime
from pathlib import Path

from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction
from django.db.models import F
from django.utils import timezone

from produtos.models import NfceReemissaoAuditoriaAgro
from produtos.nfce_reemissao_pendentes import (
    VALIDADE, BloqueioFiscal, carregar_manifesto, executar_venda, gerar_manifesto, json_canonico,
)


class Command(BaseCommand):
    help = "Planeja ou recupera NFC-e 65 com erro SHA1; não repete envio inconclusivo."

    def add_arguments(self, parser):
        parser.add_argument("--inicio", type=date.fromisoformat)
        parser.add_argument("--fim", type=date.fromisoformat)
        parser.add_argument("--lotes", type=int)
        parser.add_argument("--dry-run", action="store_true")
        parser.add_argument("--saida", type=Path, help="Arquivo novo; sem esta opção, manifesto em stdout.")
        parser.add_argument("--excluir-id", type=int, action="append", default=[],
                            help="Venda a separar para conciliação externa; repetível no dry-run.")
        parser.add_argument("--manifesto", type=Path)
        parser.add_argument("--aprovar-sha256")
        parser.add_argument("--lote", type=int)
        parser.add_argument("--piloto", type=int, help="ID de uma única venda elegível no lote.")
        parser.add_argument("--confirmar-contabil", action="store_true")
        parser.add_argument("--referencia-contabil", help="Código interno sem PII da autorização e revisão do histórico.")
        parser.add_argument("--confirmar-prova-caixa", action="store_true")

    def handle(self, *args, **opts):
        try:
            if opts["dry_run"]:
                self._dry_run(opts)
            else:
                self._executar(opts)
        except BloqueioFiscal as exc:
            raise CommandError(str(exc)) from None
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            raise CommandError("Manifesto ou arquivo inválido; não prossiga sem conferir a auditoria.") from None

    def _dry_run(self, opts):
        if (opts["inicio"] is None or opts["fim"] is None or opts["lotes"] is None
                or any(opts[k] is not None for k in ("manifesto", "aprovar_sha256", "lote", "piloto", "referencia_contabil"))
                or opts["confirmar_contabil"] or opts["confirmar_prova_caixa"]):
            raise CommandError("Dry-run exige --inicio, --fim e --lotes; não aceita execução.")
        with transaction.atomic():
            if connection.vendor == "postgresql":
                with connection.cursor() as cursor:
                    cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            documento = gerar_manifesto(opts["inicio"], opts["fim"], opts["lotes"], timezone.now(),
                                        excluir_ids=opts["excluir_id"])
        raw = json_canonico(documento) + b"\n"
        if opts["saida"]:
            with opts["saida"].open("xb") as arquivo:
                arquivo.write(raw)
        else:
            self.stdout.write(raw.decode(), ending="")
        self.stderr.write(f"SHA256 {hashlib.sha256(raw).hexdigest()}")

    def _executar(self, opts):
        if (
            opts["manifesto"] is None or opts["lote"] is None or not opts["confirmar_contabil"]
            or not re.fullmatch(r"[a-f0-9]{64}", opts["aprovar_sha256"] or "")
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{3,63}", opts["referencia_contabil"] or "")
            or any(opts[k] is not None for k in ("inicio", "fim", "lotes", "saida"))
            or opts["excluir_id"]
        ):
            raise CommandError("Execução exige --manifesto, --aprovar-sha256, --lote, --confirmar-contabil e --referencia-contabil.")
        if connection.vendor != "postgresql" or not connection.get_autocommit() or connection.in_atomic_block:
            raise CommandError("Execução exige Postgres em autocommit, sem transação externa.")
        m, digest, inicio, corte = carregar_manifesto(opts["manifesto"], opts["aprovar_sha256"], timezone.now())
        lote = opts["lote"]
        rows = [e for e in m["elegiveis"] if e["lote"] == lote]
        if not (1 <= lote <= m["lotes"] and rows):
            raise CommandError("Lote vazio ou fora do manifesto.")
        piloto = opts["piloto"]
        if piloto is not None:
            rows = [e for e in rows if e["id"] == piloto]
            if len(rows) != 1:
                raise CommandError("Piloto não pertence ao lote aprovado.")
        else:
            if not opts["confirmar_prova_caixa"]:
                raise CommandError("Lote exige piloto e --confirmar-prova-caixa.")
            lojas = set(e["loja"] for e in rows)
            pilotos_ok = set(NfceReemissaoAuditoriaAgro.objects.filter(
                manifesto=digest, loja__in=lojas, piloto=True, estado="autorizada",
                venda__nfce__status="autorizada", venda__devolvida_em__isnull=True,
                venda__nfce__tp_amb=1, venda__nfce__chave=F("chave_nova"),
                venda__devolucoes__isnull=True,
            ).exclude(venda__nfce__protocolo="").exclude(venda__nfce__xml_autorizado="").values_list("loja", flat=True))
            if lojas != pilotos_ok:
                raise CommandError("Falta piloto autorizado para uma das lojas do lote.")
        contagem = Counter()
        gerado = datetime.fromisoformat(m["gerado_em"])
        try:
            for row in rows:
                if not gerado <= timezone.now() <= gerado + VALIDADE:
                    raise CommandError("Manifesto expirou durante o lote. Não repetir tentativa auditada.")
                try:
                    resultado = executar_venda(row, digest, inicio, corte, piloto=piloto is not None,
                                               referencia=opts["referencia_contabil"])
                except BloqueioFiscal as exc:
                    contagem["bloqueada"] += 1
                    raise CommandError(f"Venda {row['id']}: {exc}. Lote interrompido.") from None
                except Exception:
                    contagem["interrompida"] += 1
                    raise CommandError(
                        f"Venda {row['id']}: execução interrompida. Confira auditoria e SEFAZ antes de qualquer nova ação."
                    ) from None
                contagem[resultado] += 1
                self.stdout.write(json.dumps({"id": row["id"], "loja": row["loja"], "resultado": resultado}))
        finally:
            self.stdout.write(json.dumps({"lote": lote, "total": len(rows), "resultados": dict(contagem)}))
