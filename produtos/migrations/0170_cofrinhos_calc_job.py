from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0169_transferencia_caixa_lojas"),
    ]

    operations = [
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofre_vila_elias_resumo",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinho_resumo",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinhos_atualizado_em",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinhos_erro",
            field=models.CharField(blank=True, default="", max_length=240),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinhos_iniciado_em",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinhos_pedido_em",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="repassevilaconfigagro",
            name="cofrinhos_status",
            field=models.CharField(blank=True, default="idle", max_length=16),
        ),
    ]
