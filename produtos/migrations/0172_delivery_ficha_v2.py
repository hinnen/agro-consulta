"""Proposta aditiva para teste. Confirmar o grafo local antes de migrar."""
from django.db import migrations,models


class Migration(migrations.Migration):
    dependencies = [('produtos','0171_nfce_reemissao_auditoria')]
    operations = [
        migrations.CreateModel(name='DeliveryFicha',fields=[
            ('produto_id',models.CharField(max_length=128,primary_key=True,serialize=False)),
            ('ativa',models.BooleanField(default=True)),
            ('complementar',models.CharField(max_length=200,blank=True)),
            ('linha',models.CharField(max_length=120,blank=True)),
            ('sabor',models.CharField(max_length=200,blank=True)),
            ('segmento',models.PositiveSmallIntegerField()),
            ('proteina',models.PositiveSmallIntegerField(null=True,blank=True)),
            ('titulo_manual',models.CharField(max_length=200,blank=True)),
            ('revisao',models.PositiveIntegerField(default=1)),
        ]),
        migrations.CreateModel(name='DeliveryTermo',fields=[
            ('id',models.BigAutoField(auto_created=True,primary_key=True,serialize=False,verbose_name='ID')),
            ('dados',models.JSONField(default=dict,blank=True)),
            ('tipo',models.CharField(max_length=16)),
            ('chave',models.CharField(max_length=240)),
            ('valor',models.CharField(max_length=200)),
        ],options={'constraints':[models.UniqueConstraint(fields=('tipo','chave'),name='delivery_termo_unico')]}),
    ]
