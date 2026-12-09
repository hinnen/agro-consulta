import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("produtos", "0162_qr_publico_conteudo_agro"),
        migrations.swappable_dependency(settings.AUTH_USER_MODEL),
    ]

    operations = [
        migrations.CreateModel(
            name="PlanogramaExpositor",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("nome", models.CharField(max_length=80)),
                ("produtos", models.JSONField(blank=True, default=list)),
                ("usuario", models.ForeignKey(
                    on_delete=django.db.models.deletion.CASCADE, to=settings.AUTH_USER_MODEL,
                )),
            ],
            options={"constraints": [models.UniqueConstraint(
                fields=("usuario", "nome"), name="planograma_expositor_usuario_nome_uniq",
            )]},
        ),
    ]
