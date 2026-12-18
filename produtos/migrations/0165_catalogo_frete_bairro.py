from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("produtos", "0164_catalogo_operacao")]

    operations = [
        migrations.AddField(
            model_name="catalogodeliveryconfig",
            name="fretes_bairro",
            field=models.JSONField(blank=True, default=dict),
        ),
        migrations.AddField(
            model_name="pedidoentrega",
            name="frete_catalogo",
            field=models.DecimalField(blank=True, decimal_places=2, max_digits=10, null=True),
        ),
    ]
