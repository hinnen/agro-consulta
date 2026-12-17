"""Prova isolada da transferência; exige banco descartável explicitamente indicado."""
import json
import os
import sys
import uuid
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if os.environ.get('AGRO_REPASSE_DB_DESCARTAVEL') != '1':
    raise SystemExit('Use somente banco local descartável: AGRO_REPASSE_DB_DESCARTAVEL=1')
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'config.settings')
import django
django.setup()
from django.contrib.auth import get_user_model
from django.db import transaction
from django.test import RequestFactory
from django.utils import timezone
from produtos.models import MovimentoCaixa, RepasseVilaCentroAgro, SessaoCaixa, TransferenciaCaixaLojasAgro
from produtos.repasse_vila_util import reconstruir_deltas_acumulado
from produtos.views_repasse_vila import api_transferencia_caixa_lojas

with transaction.atomic():
    user = get_user_model().objects.create_user(username='repasse_' + uuid.uuid4().hex[:12])
    vila = SessaoCaixa.objects.create(usuario=user, ponto_caixa='vila', valor_abertura=100)
    centro = SessaoCaixa.objects.create(usuario=user, ponto_caixa='gaveta', valor_abertura=100)
    atual = vila
    def enviar(sentido, chave, valor='20'):
        req = RequestFactory().post('/api/repasse-vila/transferir-caixa/', data=json.dumps(dict(sentido=sentido, chave=chave, valor=valor, quem_levou='Operador', pin='1234')), content_type='application/json')
        req.user = user
        resp = api_transferencia_caixa_lojas(req)
        return resp.status_code, json.loads(resp.content)
    with patch('produtos.views_repasse_vila.operador_label_de_pin', return_value=(True, 'Operador', '')), patch('produtos.caixa_util.obter_caixa_vila_aberto', return_value=vila), patch('produtos.caixa_util.obter_caixa_gaveta_aberto', return_value=centro), patch('produtos.caixa_util.obter_sessao_caixa_aberta_request', side_effect=lambda r: atual):
        base = MovimentoCaixa.objects.count()
        for sentido, origem, destino in [('vila_centro', vila, centro), ('centro_vila', centro, vila)]:
            atual = origem
            chave = str(uuid.uuid4())
            code, primeira = enviar(sentido, chave)
            assert code == 200 and primeira['ok'], primeira
            code, repetida = enviar(sentido, chave)
            assert code == 200 and repetida['ja_registrada'] and repetida['id'] == primeira['id']
            rep = TransferenciaCaixaLojasAgro.objects.get(pk=primeira['id'])
            assert rep.movimento_saida.sessao_caixa_id == origem.pk
            assert rep.movimento_entrada.sessao_caixa_id == destino.pk
            assert rep.movimento_saida.tipo == 'retirada' and rep.movimento_entrada.tipo == 'reforco'
            assert rep.movimento_saida.valor == rep.movimento_entrada.valor == 20
            assert enviar(sentido, chave, '21')[0] == 409
            assert enviar(sentido, str(uuid.uuid4()), '99999')[0] == 400
        assert MovimentoCaixa.objects.count() == base + 4
        atual = vila
        with patch('produtos.caixa_util.obter_caixa_gaveta_aberto', return_value=None):
            assert enviar('vila_centro', str(uuid.uuid4()))[0] == 400
        assert MovimentoCaixa.objects.count() == base + 4
        # Falha na segunda escrita precisa desfazer também a primeira.
        real_create = MovimentoCaixa.objects.create
        def criar(**kw):
            if kw['tipo'] == 'reforco':
                raise RuntimeError('Falha simulada na entrada')
            return real_create(**kw)
        with patch.object(MovimentoCaixa.objects, 'create', side_effect=criar):
            try:
                enviar('vila_centro', str(uuid.uuid4()))
            except RuntimeError:
                pass
            else:
                raise AssertionError('Falha não foi simulada')
        assert MovimentoCaixa.objects.count() == base + 4
        # A abertura mantém o maior percentual histórico sem consultar o
        # acumulado duas vezes; a confirmação e seus movimentos não mudam.
        dia = timezone.localdate()
        RepasseVilaCentroAgro.objects.filter(data_ref=dia).update(percentual_lucro=50)
        assert enviar('vila_centro', str(uuid.uuid4()), '10')[0] == 200
        with patch('produtos.repasse_vila_util._atualizar_delta_cache') as atualizar, \
             patch('produtos.repasse_vila_util._preencher_cache_faltante'), \
             patch('produtos.repasse_vila_util.acumulado_anterior') as acumulado:
            resultado = reconstruir_deltas_acumulado(ate=dia, incluir_acumulado=False)
            atualizar.assert_called_once_with(dia, percentual_lucro=50)
            acumulado.assert_not_called()
            assert 'acumulado_bruto' not in resultado
    transaction.set_rollback(True)
print('VERIFY_TRANSFERENCIA_OK: dois sentidos, saldo real, repetição, conflito, saldo insuficiente, caixa fechado e rollback')
