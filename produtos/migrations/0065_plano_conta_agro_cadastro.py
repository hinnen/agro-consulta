# Generated manually — cadastro oficial planos CP + seed CSV

from django.conf import settings
from django.db import migrations, models
import django.db.models.deletion


def seed_planos(apps, schema_editor):
    # Modelo histórico: o modelo atual já tem colunas criadas em migrações seguintes.
    # Banco que já aplicou esta migração não roda de novo.
    import csv
    from pathlib import Path

    Plano = apps.get_model("produtos", "PlanoContaAgro")
    Alias = apps.get_model("produtos", "PlanoContaAliasAgro")
    from produtos.plano_conta_agro_util import _csv_niveis_path, _csv_mapa_path, _tipo_from_csv

    niveis = _csv_niveis_path()
    if niveis.is_file():
        with niveis.open(encoding="utf-8-sig", newline="") as fh:
            for row in csv.DictReader(fh, delimiter=";"):
                nome = (row.get("Plano oficial") or row.get("plano oficial") or "").strip()
                if not nome:
                    continue
                Plano.objects.get_or_create(
                    nome=nome,
                    defaults={
                        "tipo": _tipo_from_csv(row.get("Tipo") or row.get("tipo") or ""),
                        "grupo": (row.get("Grupo") or row.get("grupo") or "").strip()[:120],
                        "observacao": (row.get("Observação") or row.get("Observacao") or row.get("observação") or "").strip()[:400],
                        "ativo": True,
                    },
                )
    mapa = _csv_mapa_path()
    if mapa.is_file():
        with mapa.open(encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh, delimiter=";")
            cols = {(c or "").strip().lower(): c for c in (reader.fieldnames or [])}
            k_ant = cols.get("nome antigo (como está no cp)") or cols.get("nome antigo")
            k_ofi = cols.get("nome oficial")
            if k_ant and k_ofi:
                for row in reader:
                    antigo = (row.get(k_ant) or "").strip()
                    oficial = (row.get(k_ofi) or "").strip()
                    if not antigo or not oficial or antigo == oficial:
                        continue
                    plano = Plano.objects.filter(nome=oficial).first()
                    if plano:
                        Alias.objects.get_or_create(grafia=antigo, defaults={"plano": plano})


def noop_reverse(apps, schema_editor):
    pass


class Migration(migrations.Migration):

    dependencies = [
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
        ("produtos", "0064_dispenser_a6_biblioteca_compartilhada"),
    ]

    operations = [
        migrations.CreateModel(
            name="PlanoContaAgro",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("nome", models.CharField(db_index=True, max_length=200, unique=True)),
                (
                    "tipo",
                    models.CharField(
                        blank=True,
                        choices=[("fixa", "Fixa"), ("variavel", "Variável"), ("outra", "Outra")],
                        default="outra",
                        max_length=16,
                    ),
                ),
                ("grupo", models.CharField(blank=True, default="", max_length=120)),
                ("observacao", models.CharField(blank=True, default="", max_length=400)),
                ("ativo", models.BooleanField(db_index=True, default=True)),
                ("criado_em", models.DateTimeField(auto_now_add=True)),
                ("atualizado_em", models.DateTimeField(auto_now=True)),
            ],
            options={
                "verbose_name": "Plano de conta Agro",
                "verbose_name_plural": "Planos de conta Agro",
                "ordering": ["nome"],
            },
        ),
        migrations.CreateModel(
            name="PlanoContaAliasAgro",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("grafia", models.CharField(db_index=True, max_length=200, unique=True)),
                ("criado_em", models.DateTimeField(auto_now_add=True)),
                (
                    "criado_por",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="plano_conta_aliases",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
                (
                    "plano",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="aliases",
                        to="produtos.planocontaagro",
                    ),
                ),
            ],
            options={
                "verbose_name": "Alias plano de conta",
                "verbose_name_plural": "Aliases plano de conta",
                "ordering": ["grafia"],
            },
        ),
        migrations.RunPython(seed_planos, noop_reverse),
    ]
