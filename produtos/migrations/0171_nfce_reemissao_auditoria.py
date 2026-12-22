import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("produtos", "0170_cofrinhos_calc_job"),
        # No corte isolado, a ponte 0168 da teste não está presente.
        ("produtos", "0165_catalogo_frete_bairro"),
    ]

    operations = [
        migrations.CreateModel(
            name="NfceReemissaoAuditoriaAgro",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("documento_anterior_id", models.PositiveBigIntegerField()),
                ("manifesto", models.CharField(db_index=True, max_length=64)),
                ("lote", models.PositiveSmallIntegerField()),
                ("loja", models.CharField(max_length=8)),
                ("piloto", models.BooleanField(default=False)),
                ("estado", models.CharField(max_length=24)),
                ("chave_anterior", models.CharField(max_length=44)),
                ("chave_nova", models.CharField(blank=True, default="", max_length=44)),
                ("evidencia", models.CharField(max_length=64)),
                ("referencia_aprovacao", models.CharField(max_length=64)),
                ("consulta_anterior", models.CharField(blank=True, default="", max_length=32)),
                ("resultado", models.CharField(blank=True, default="", max_length=32)),
                ("criado_em", models.DateTimeField(auto_now_add=True)),
                ("atualizado_em", models.DateTimeField(auto_now=True)),
                ("venda", models.OneToOneField(
                    on_delete=django.db.models.deletion.PROTECT,
                    related_name="nfce_recuperacao", to="produtos.vendaagro",
                )),
            ],
            options={"constraints": [
                models.UniqueConstraint(fields=("manifesto", "loja"), condition=models.Q(piloto=True),
                                        name="nfce_recuperacao_um_piloto_loja"),
            ]},
        ),
    ]
