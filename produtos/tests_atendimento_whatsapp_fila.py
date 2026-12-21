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
        # O estado do painel carrega a configuração antes de paginar a fila.
        # Preparar esse cache também quando este teste roda sozinho.
        from produtos.atendimento_whatsapp_bot_config import carregar_bot_leve

        carregar_bot_leve()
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

    def test_tempos_compartilhados_e_apoio_nas_duas_lojas(self):
        from produtos import atendimento_whatsapp_bot_config as config
        from produtos import views_atendimento_whatsapp as views
        from produtos.models import WhatsAppBotConfigAgro

        self.addCleanup(setattr, config.carregar_bot_leve, "_cache", {})
        original = {"bot_ligado": False, "poll_saida_seg": 25, "separar_lojas": True,
                    "por_loja": {"vila": {"msg_ausencia": "Vila"}}, "dado_legado": "preservar"}
        obj = WhatsAppBotConfigAgro.objects.create(chave=config.CHAVE_DEFAULT, dados=original)
        self.criar("centro", 360)
        self.criar("vila", 359)
        self.assertEqual(wa.contar_esperando()["alerta_vila"], 1)
        tempos = {"fila_atencao_min": 2, "fila_apoio_min": 6}
        req = RequestFactory().post("/", {"tempos_fila": tempos}, content_type="application/json")
        self.assertEqual(views.api_atendimento_whatsapp_bot_salvar(req).status_code, 401)
        req.user = SimpleNamespace(is_authenticated=True)
        req.session = {}
        with patch.object(views, "_autor_wa", return_value="Ana"), patch.object(views, "_parar_audio_se_desligado") as audio:
            res = views.api_atendimento_whatsapp_bot_salvar(req)
            self.assertEqual(res.status_code, 200)
            audio.assert_not_called()
        obj.refresh_from_db()
        self.assertEqual(obj.dados, {**original, **tempos})
        self.assertEqual(obj.atualizado_por, "Ana")
        req = RequestFactory().get("/")
        req.user = SimpleNamespace(is_authenticated=True)
        req.session = {}
        with patch.object(views, "serializar_ponte", return_value={}), patch.object(views, "_id_audio_texto", return_value=0):
            estado = json.loads(views.api_atendimento_whatsapp_estado(req).content)
        self.assertEqual(estado["bot"]["fila_apoio_min"], 6)
        self.assertEqual(estado["bot"]["fila_atencao_min"], 2)
        self.assertEqual(estado["esperando"]["alerta_vila"], 2)
        self.assertEqual(estado["esperando"]["alerta_centro"], 1)

    def test_tempos_invalidos_nao_salvam_nem_mudam_o_robo(self):
        from produtos import atendimento_whatsapp_bot_config as config
        from produtos import views_atendimento_whatsapp as views

        self.addCleanup(setattr, config.carregar_bot_leve, "_cache", {})
        config.salvar_bot({"bot_ligado": False})
        antes = config.carregar_bot()
        for a, b in [(0, 6), (2.5, 6), (True, 6), (3, 3), (10, 4), (1, 1441), (1, None)]:
            with self.subTest(a=a, b=b):
                tempos = {"fila_atencao_min": a, "fila_apoio_min": b}
                req = RequestFactory().post("/", {"tempos_fila": tempos}, content_type="application/json")
                req.user = SimpleNamespace(is_authenticated=True)
                req.session = {}
                with patch.object(views, "_autor_wa", return_value="Ana"):
                    self.assertEqual(views.api_atendimento_whatsapp_bot_salvar(req).status_code, 400)
                with self.assertRaises(ValueError):
                    config.salvar_bot({**tempos, "bot_ligado": True})
        self.assertEqual(config.carregar_bot(), antes)

    def test_outra_aba_preserva_tempos_e_padrao_restaura(self):
        from produtos import atendimento_whatsapp_bot_config as config

        self.addCleanup(setattr, config.carregar_bot_leve, "_cache", {})
        config.salvar_bot({"fila_atencao_min": 4, "fila_apoio_min": 8, "separar_lojas": False})
        config.salvar_bot({"bot_ligado": False, "poll_saida_seg": 25})
        self.assertEqual([config.carregar_bot()[k] for k in config.CAMPOS_FILA], [4, 8])
        config.resetar_bot()
        self.assertEqual([config.carregar_bot()[k] for k in config.CAMPOS_FILA], [5, 10])

    def test_responder_sem_loja_escolhe_vila_sem_aviso_de_transferencia(self):
        from produtos.atendimento_whatsapp_bot_config import salvar_bot

        salvar_bot({"bot_ligado": False, "separar_lojas": True, "xfer_avisar_cliente": True})
        c = self.criar("pendente", 900)
        m, erro = wa.enviar_loja(conversa_id=c.pk, texto="Bom dia", loja_painel="vila")
        self.assertFalse(erro)
        c.refresh_from_db()
        self.assertEqual(c.loja, "vila")
        self.assertEqual(m.conversa.loja, "vila")
        self.assertTrue(c.aguardando_loja)
        wa.marcar_enviadas([m.pk], wa_id="fila-vila-1")
        c.refresh_from_db()
        self.assertFalse(c.aguardando_loja)
        self.assertEqual(list(Mensagem.objects.filter(conversa=c).values_list("texto", flat=True)), ["Bom dia"])

    def test_resolvida_sem_loja_reabre_apos_escolha_explicita(self):
        from produtos.atendimento_whatsapp_bot_config import salvar_bot

        salvar_bot({"bot_ligado": False, "separar_lojas": True})
        c = self.criar("pendente", 300)
        wa.arquivar_conversa(c.pk, sync_zap=False)
        with patch.object(wa, "pedir_arquivar_zap") as pedido:
            m, erro = wa.enviar_loja(conversa_id=c.pk, texto="Bom dia", loja_painel="centro")
            self.assertFalse(erro)
            pedido.assert_called_once_with(c.pk, arquivar=False)
        c.refresh_from_db()
        self.assertFalse(c.arquivada)
        self.assertEqual(c.loja, "centro")
        wa.marcar_enviadas([m.pk], wa_id="fila-centro-1")
        c.refresh_from_db()
        self.assertFalse(c.aguardando_loja)

    def test_dois_atendentes_sinal_visivel_so_na_conversa_certa(self):
        from produtos import views_atendimento_whatsapp as views

        c, outra = self.criar("vila", 40), self.criar("centro", 30)
        self.addCleanup(cache.delete, chave_digitacao(c.pk))
        req = RequestFactory().post("/", {"conversa_id": c.pk, "aba": "janelaA1"}, content_type="application/json")
        req.user = SimpleNamespace(is_authenticated=True)
        req.session = {}
        with patch("produtos.pdv_transf_loja_util.peek_operador_pdv", return_value=(True, "Ana")):
            self.assertEqual(views.api_atendimento_whatsapp_digitacao(req).status_code, 200)
        for conversa, nome in ((c, "Ana"), (outra, None)):
            req = RequestFactory().get("/", {"conversa_id": conversa.pk})
            req.user = SimpleNamespace(is_authenticated=True)
            req.session = {}
            with patch.object(views, "_id_audio_texto", return_value=0):
                dados = json.loads(views.api_atendimento_whatsapp_mensagens(req).content)
            self.assertEqual((dados["equipe"] or {}).get("nome"), nome)
