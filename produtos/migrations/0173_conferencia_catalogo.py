from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("produtos", "0172_delivery_ficha_v2")]
    operations = [
        migrations.AddField(
            model_name="pedidoentrega",
            name="conferencia_catalogo",
            field=models.JSONField(default=dict, blank=True),
        )
    ]
