"""Provas da fila sem comunicação com o WhatsApp."""
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

from django.core.cache import cache
from django.test import RequestFactory, TestCase
from django.utils import timezone

from produtos import atendimento_whatsapp_util as wa
from produtos.atendimento_whatsapp_fila import chave_digitacao, iniciar_espera
from produtos.models import WhatsAppConversaAgro as Conversa, WhatsAppMensagemAgro as Mensagem


class FilaCompartilhadaTests(TestCase):
    def setUp(self):
        self.agora = timezone.now().replace(microsecond=0)
        tempo = patch("django.utils.timezone.now", return_value=self.agora)
        tempo.start()
        self.addCleanup(tempo.stop)
        fotos = patch.object(wa, "agendar_foto_do_contato")
        fotos.start()
        self.addCleanup(fotos.stop)

    def criar(self, loja, segundos):
        cid = Conversa.objects.count() + 1
        c = Conversa(jid=f"ensaio{cid}", loja=loja, nome=f"Exemplo {cid}", extras={"vip": True})
        iniciar_espera(c, self.agora - timedelta(seconds=segundos))
        c.save()
        return c

    def test_total_alertas_e_limite_de_dez_minutos(self):
        for loja, segundos in [("centro", 599), ("vila", 600), ("pendente", 10), ("centro", 700)]:
            self.criar(loja, segundos)
        self.assertEqual(wa.contar_esperando(), {
            "todas": 4, "centro": 3, "vila": 1, "pendente": 1, "alerta_centro": 4, "alerta_vila": 2,
        })
        self.assertEqual([r["espera_seg"] for r in wa.listar_conversas(loja="espera")], [700, 600, 599, 10])

    def test_primeira_pergunta_sobrevive_texto_bot_leitura_e_transferencia(self):
        c = self.criar("centro", 900)
        iniciar_espera(c, self.agora)
        wa._enfileirar_saida(c, "Menu", direcao="bot", ja_enviado=True)
        wa.marcar_lidas(c.pk)
        c, erro = wa.transferir_conversa(c.pk, "vila")
        self.assertFalse(erro)
        self.assertTrue(c.extras["vip"])
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 900)
        self.assertEqual(wa.contar_esperando()["vila"], 1)
        self.assertEqual(wa.listar_conversas(loja="centro"), [])

    def test_resposta_tira_da_fila_e_repasse_reabre_sem_espera_antiga(self):
        c = self.criar("centro", 720)
        wa._enfileirar_saida(c, "Vou passar", direcao="out", ja_enviado=True)
        wa.marcar_nao_lida(c.pk)
        self.assertEqual(wa.listar_conversas(loja="espera"), [])
        self.assertEqual(wa.contar_esperando()["todas"], 0)
        c, erro = wa.transferir_conversa(c.pk, "vila")
        self.assertFalse(erro)
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 0)
        self.assertGreater(c.nao_lidas, 0)
        wa.arquivar_conversa(c.pk, sync_zap=False)
        self.assertEqual(wa.contar_esperando()["todas"], 0)
        self.assertEqual(wa.listar_conversas(loja="arquivadas")[0]["id"], c.pk)

    def test_cliente_reabre_resolvida_e_segunda_mensagem_nao_zera(self):
        jid = "5511990001111@s.whatsapp.net"
        c = Conversa.objects.create(jid=jid, telefone="5511990001111", loja="vila", arquivada=True)
        with patch("django.utils.timezone.now", return_value=self.agora - timedelta(minutes=7)):
            wa.processar_entrada(jid=jid, texto="Tem ração?", wa_id="fila1")
        wa.processar_entrada(jid=jid, texto="De 15 kg", wa_id="fila2")
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 420)
        wa.processar_entrada(jid=jid, texto="Tem sim", wa_id="fila3", de_mim=True)
        self.assertEqual(wa.contar_esperando()["todas"], 0)
        self.assertEqual(wa.listar_conversas(loja="vila")[0]["id"], c.pk)

    def test_antigas_sem_marcador_ignoram_menu_e_reacao(self):
        c = Conversa.objects.create(jid="legado", loja="pendente", aguardando_loja=True, ultima_em=self.agora)
        Mensagem.objects.create(conversa=c, direcao="in", texto="Oi", criado_em=self.agora-timedelta(minutes=8))
        Mensagem.objects.create(conversa=c, direcao="bot", texto="Menu")
        Mensagem.objects.create(conversa=c, direcao="in", tipo_midia="reaction", texto="ok")
        Conversa.objects.create(jid="busca", loja="pendente", origem_abertura="loja")
        self.assertEqual([r["espera_seg"] for r in wa.listar_conversas(loja="espera")], [480])

        nova = Mensagem.objects.create(conversa=c, direcao="in", texto="Tem alguém?")
        iniciar_espera(c, self.agora, mensagem_id=nova.pk)
        c.save()
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 480)

    def test_resumo_e_fila_usam_mesmo_relogio(self):
        from produtos.atendimento_whatsapp_resumo import resumo_lojas

        c = self.criar("centro", 720)
        Mensagem.objects.create(conversa=c, direcao="in", texto="E o preço?")
        centro = resumo_lojas("hoje")["lojas"][0]
        self.assertEqual(centro["maior_espera"], "12 min")
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 720)

    def test_prioridade_antes_do_limite_e_pagina_seguinte(self):
        Conversa.objects.bulk_create([
            Conversa(jid=f"pag{i}", nome="Exemplo", loja="vila", aguardando_loja=True,
                     ultima_em=self.agora - timedelta(minutes=i)) for i in range(83)
        ])
        with patch.object(wa, "_preencher_nomes_da_tela"), self.assertNumQueries(1):
            rows = wa.listar_conversas(loja="espera")
        self.assertEqual(len(rows), 80)
        self.assertEqual(rows[0]["espera_seg"], 82*60)
        self.assertEqual(len(wa.listar_conversas(loja="espera", offset=80)), 3)

    def test_digitacao_exige_login_e_nao_altera_conversa(self):
        from produtos.views_atendimento_whatsapp import api_atendimento_whatsapp_digitacao as view

        c = self.criar("vila", 14)
        req = RequestFactory().post("/", {"conversa_id": c.pk, "aba": "janela123", "nome": "Ignorar"},
                                    content_type="application/json")
        self.assertEqual(view(req).status_code, 401)
        req.user = SimpleNamespace(is_authenticated=True)
        req.session = {}
        with patch("produtos.pdv_transf_loja_util.peek_operador_pdv", return_value=(True, "Ana")):
            self.assertEqual(view(req).status_code, 200)
        key = chave_digitacao(c.pk)
        self.addCleanup(cache.delete, key)
        sinal = cache.get(key)
        self.assertEqual(sinal["nome"], "Ana")
        self.assertEqual(sinal["ate"], int(self.agora.timestamp())+12)
        self.assertNotIn("Ignorar", json.dumps(sinal))
        c.refresh_from_db()
        self.assertTrue(c.aguardando_loja)
        self.assertEqual(c.nao_lidas, 0)
        self.assertEqual(req.session, {})
