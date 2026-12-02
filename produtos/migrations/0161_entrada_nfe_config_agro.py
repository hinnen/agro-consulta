from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0160_catalogo_home_primeiro"),
    ]

    operations = [
        migrations.CreateModel(
            name="EntradaNfeConfigAgro",
            fields=[
                (
                    "id",
                    models.BigAutoField(
                        auto_created=True,
                        primary_key=True,
                        serialize=False,
                        verbose_name="ID",
                    ),
                ),
                (
                    "confiar_ean_opcional_caixa",
                    models.BooleanField(
                        default=False,
                        help_text=(
                            "Se verdadeiro, EAN opcional e EAN da caixa (embalagem NF) "
                            "contam como conferência de barras na etapa 3."
                        ),
                    ),
                ),
                ("atualizado_em", models.DateTimeField(auto_now=True)),
                (
                    "atualizado_por",
                    models.CharField(blank=True, default="", max_length=120),
                ),
            ],
            options={
                "verbose_name": "Entrada NF · config",
                "verbose_name_plural": "Entrada NF · config",
            },
        ),
    ]
