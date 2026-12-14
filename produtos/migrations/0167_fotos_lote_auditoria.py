# Central de fotos — campos da conferência, do recibo e do operador.
# Aditiva. Não apaga lote antigo. Desligar a Central não apaga este histórico.

from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0166_fotos_lote"),
    ]

    operations = [
        migrations.AddField(
            model_name="fotoloteagro",
            name="conteudo_sha",
            field=models.CharField(blank=True, default="", max_length=64),
        ),
        migrations.AddField(
            model_name="fotoloteagro",
            name="empresa_id",
            field=models.IntegerField(blank=True, db_index=True, null=True),
        ),
        migrations.AddField(
            model_name="fotoloteagro",
            name="expira_em",
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="fotoloteagro",
            name="operador_user_id",
            field=models.IntegerField(blank=True, db_index=True, null=True),
        ),
        migrations.AddField(
            model_name="fotoloteitemagro",
            name="confirmacao",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="fotoloteitemagro",
            name="produto_pk",
            field=models.IntegerField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name="fotoloteitemagro",
            name="recibo",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="fotoloteitemagro",
            name="sha_original",
            field=models.CharField(blank=True, default="", max_length=64),
        ),
    ]
