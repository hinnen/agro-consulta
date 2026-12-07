from django.db import migrations, models
import django.db.models.deletion
import django.utils.timezone


class Migration(migrations.Migration):

    dependencies = [
        ("produtos", "0157_whatsapp_figurinha"),
    ]

    operations = [
        migrations.CreateModel(
            name="WhatsAppConversaoVendaAgro",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("telefone_bruto", models.CharField(blank=True, default="", max_length=40)),
                ("telefone_normalizado", models.CharField(blank=True, db_index=True, default="", max_length=32)),
                (
                    "resultado",
                    models.CharField(
                        choices=[
                            ("vendeu", "Vendeu (casada)"),
                            ("fora_da_metrica", "Fora da métrica"),
                        ],
                        db_index=True,
                        max_length=24,
                    ),
                ),
                ("motivo", models.CharField(blank=True, default="", max_length=120)),
                ("fonte", models.CharField(blank=True, db_index=True, default="ensaio_simulado", max_length=40)),
                ("payload", models.JSONField(blank=True, default=dict)),
                ("criado_em", models.DateTimeField(db_index=True, default=django.utils.timezone.now)),
                (
                    "conversa",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="conversoes_venda",
                        to="produtos.whatsappconversaagro",
                    ),
                ),
            ],
            options={
                "verbose_name": "Conversão venda WhatsApp",
                "verbose_name_plural": "Conversões venda WhatsApp",
                "ordering": ["-id"],
            },
        ),
        migrations.AddIndex(
            model_name="whatsappconversaovendaagro",
            index=models.Index(fields=["resultado", "criado_em"], name="wa_conv_venda_res_cri_idx"),
        ),
    ]
