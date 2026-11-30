from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0159_etiqueta_preco_ok_por"),
    ]

    operations = [
        migrations.AddField(
            model_name="catalogodeliveryconfig",
            name="home_primeiro",
            field=models.CharField(
                choices=[
                    ("categorias", "Categorias primeiro"),
                    ("destaques", "Destaques / mais pedidos primeiro"),
                ],
                default="categorias",
                help_text="Na home do catálogo: categorias em cima ou faixa de destaques/mais pedidos.",
                max_length=20,
            ),
        ),
    ]
