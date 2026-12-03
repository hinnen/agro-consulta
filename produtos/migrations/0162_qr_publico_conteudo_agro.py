import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0161_entrada_nfe_config_agro"),
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
    ]

    operations = [
        migrations.CreateModel(
            name="QrPublicoConteudoAgro",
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
                ("chave", models.CharField(default="default", max_length=32, unique=True)),
                (
                    "modo",
                    models.CharField(
                        choices=[
                            ("imagem", "Imagem"),
                            ("redirect", "Redirecionamento"),
                            ("html", "HTML (futuro)"),
                        ],
                        default="imagem",
                        max_length=16,
                    ),
                ),
                (
                    "titulo",
                    models.CharField(
                        blank=True,
                        default="Aniversário da loja",
                        max_length=120,
                    ),
                ),
                ("imagem", models.BinaryField(blank=True, null=True)),
                ("imagem_mime", models.CharField(blank=True, default="", max_length=40)),
                ("imagem_hash", models.CharField(blank=True, default="", max_length=32)),
                ("redirect_url", models.URLField(blank=True, default="")),
                ("html_corpo", models.TextField(blank=True, default="")),
                ("atualizado_em", models.DateTimeField(auto_now=True)),
                (
                    "atualizado_por",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="qr_publico_conteudos",
                        to=settings.AUTH_USER_MODEL,
                    ),
                ),
            ],
            options={
                "verbose_name": "Conteúdo público /qr/",
                "verbose_name_plural": "Conteúdos públicos /qr/",
            },
        ),
    ]
