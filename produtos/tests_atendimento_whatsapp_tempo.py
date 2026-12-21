"""Tempo dos atendimentos no Zap. Sem ponte e sem envio a clientes."""
from datetime import datetime, timezone as tz
from unittest.mock import patch
from zoneinfo import ZoneInfo

from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from produtos import atendimento_whatsapp_bot_config as config
from produtos import atendimento_whatsapp_util as wa
from produtos.atendimento_whatsapp_fila import iniciar_espera
from produtos.atendimento_whatsapp_resumo import resumo_lojas
from produtos.atendimento_whatsapp_tempo import RelogioAtendimento
from produtos.models import WhatsAppConversaAgro as Conversa, WhatsAppMensagemAgro as Mensagem


def em(dia, hora, minuto=0, segundo=0):
    local = datetime(2026, 12, dia, hora, minuto, segundo, tzinfo=ZoneInfo("America/Sao_Paulo"))
    return local.astimezone(tz.utc)


class ExpedienteTests(SimpleTestCase):
    def setUp(self):
        self.enterContext(timezone.override("America/Sao_Paulo"))
        self.cfg = dict(config.BOT_DEFAULT, contar_so_expediente=True)

    def test_corridos_continuam_padrao(self):
        relogio = RelogioAtendimento(config.BOT_DEFAULT, em(21, 8, 5))
        self.assertEqual(relogio.segundos("vila", em(20, 8)), 24 * 3600 + 300)
        self.assertFalse(relogio.pausar_som)
        self.assertEqual(relogio.segundos("vila", em(21, 9)), 0)

    def test_antes_da_abertura_e_apos_fechamento(self):
        relogio = RelogioAtendimento(self.cfg, em(21, 18))
        self.assertFalse(relogio.aberto("vila"))
        self.assertTrue(relogio.aberto("centro"))
        self.assertEqual(relogio.segundos("vila", em(21, 5), em(21, 7)), 0)
        self.assertEqual(relogio.segundos("vila", em(21, 7, 58), em(21, 8, 3, 15)), 195)
        self.assertEqual(relogio.segundos("vila", em(21, 17, 55), em(22, 8, 5)), 600)

    def test_domingo_e_origem_sem_loja(self):
        relogio = RelogioAtendimento(self.cfg, em(21, 8, 5))
        self.assertEqual(relogio.segundos("vila", em(19, 17, 55)), 600)
        self.assertEqual(relogio.segundos("centro", em(19, 17, 55)), 4 * 3600 + 300)
        self.assertEqual(relogio.segundos("pendente", em(19, 17, 55)), 4 * 3600 + 300)

    def test_feriado_fechado_e_horario_especial(self):
        self.cfg["feriados_vila"] = {"2026-12-25": {"modo": "fechado"}}
        self.cfg["feriados_centro"] = {"2026-12-25": {"modo": "outro", "ini": "10:00", "fim": "12:00"}}
        relogio = RelogioAtendimento(self.cfg, em(25, 11))
        self.assertFalse(relogio.aberto("vila"))
        self.assertTrue(relogio.aberto("centro"))
        self.assertEqual(relogio.segundos("centro", em(25, 8)), 3600)
        self.assertEqual(relogio.segundos("vila", em(24, 17, 58), em(26, 8, 3)), 300)

    def test_ambas_sem_somar_em_dobro_nem_contar_intervalos_fechados(self):
        self.cfg["expediente_compartilhado"] = True
        self.cfg["feriados_centro"] = {"2026-12-25": {"modo": "outro", "ini": "06:00", "fim": "07:00"}}
        relogio = RelogioAtendimento(self.cfg, em(21, 18, 30))
        self.assertTrue(relogio.aberto("vila"))
        self.assertEqual(relogio.segundos("vila", em(21, 7)), 10.5 * 3600)
        self.assertEqual(relogio.segundos("centro", em(25, 6), em(25, 9)), 7200)

    def test_turno_noturno_termina_no_dia_seguinte(self):
        grade = {str(i): {"ativo": False, "ini": "08:00", "fim": "18:00"} for i in range(7)}
        grade["1"] = {"ativo": True, "ini": "22:00", "fim": "02:00"}
        self.cfg["horario_por_dia_vila"] = grade
        relogio = RelogioAtendimento(self.cfg, em(22, 1))
        self.assertTrue(relogio.aberto("vila"))
        self.assertEqual(relogio.segundos("vila", em(21, 0)), 3 * 3600)
        self.assertEqual(relogio.segundos("vila", em(21, 23), em(22, 4)), 3 * 3600)


class ContadoresTests(TestCase):
    def setUp(self):
        self.agora = em(21, 18, 30)
        self.addCleanup(setattr, config.carregar_bot_leve, "_cache", {})
        self.enterContext(timezone.override("America/Sao_Paulo"))
        self.enterContext(patch("django.utils.timezone.now", side_effect=lambda: self.agora))
        self.enterContext(patch.object(wa, "_preencher_nomes_da_tela"))
        self.enterContext(patch.object(wa, "agendar_foto_do_contato"))
        config.salvar_bot({"bot_ligado": False, "separar_lojas": True, "contar_so_expediente": True})

    def conversa(self, loja, inicio, resposta=None):
        c = Conversa(jid=f"tempo{Conversa.objects.count()}", nome="Teste", loja=loja)
        if not resposta:
            iniciar_espera(c, inicio)
        c.save()
        for direcao, quando in (("in", inicio), ("out", resposta)):
            if quando:
                m = Mensagem.objects.create(conversa=c, direcao=direcao, texto="Teste")
                Mensagem.objects.filter(pk=m.pk).update(criado_em=quando)
        return c

    def test_painel_fila_e_alerta_30_antes_e_depois_da_abertura(self):
        self.conversa("vila", em(21, 17, 31))
        fila = wa.listar_conversas(loja="espera")
        self.assertTrue(fila[0]["tempo_pausado"])
        self.assertEqual(fila[0]["espera_seg"], 29 * 60)
        painel = resumo_lojas("hoje")["lojas"][1]
        self.assertEqual((painel["maior_espera"], painel["alerta_30"], painel["sem_resposta"]), ("29 min", 0, 1))
        self.agora = em(22, 8, 1)
        painel = resumo_lojas("7")["lojas"][1]
        self.assertEqual((painel["maior_espera"], painel["alerta_30"]), ("30 min", 1))
        self.assertFalse(wa.listar_conversas(loja="espera")[0]["tempo_pausado"])

    def test_media_e_quantidades_nos_tres_periodos(self):
        self.conversa("vila", em(19, 17, 55), em(21, 8, 5))
        self.conversa("vila", em(21, 7), em(21, 8, 20))
        self.conversa("vila", em(21, 18, 10))
        for periodo in ("hoje", "7", "30"):
            painel = resumo_lojas(periodo)["lojas"][1]
            self.assertEqual(painel["primeira"], "15 min")
            self.assertEqual(painel["maior_espera"], "0 s")
            self.assertEqual((painel["respondidos"], painel["sem_resposta"]), (2, 1))
        config.salvar_tempos_fila({"contar_so_expediente": False})
        painel = resumo_lojas("hoje")["lojas"][1]
        self.assertEqual(painel["maior_espera"], "20 min")
        self.assertEqual(painel["primeira"], "19 h 45 min")
        self.assertEqual(painel["respondidos"], 2)

    def test_sem_loja_conta_uma_vez_no_centro(self):
        self.conversa("pendente", em(21, 18, 20))
        centro, vila = resumo_lojas("hoje")["lojas"]
        self.assertEqual((centro["sem_resposta"], centro["maior_espera"], vila["sem_resposta"]), (1, "10 min", 0))
        self.assertEqual(wa.contar_esperando()["alerta_vila"], 1)

    def test_ordem_e_apoio_antes_da_paginacao(self):
        vila = self.conversa("vila", em(21, 17, 59))
        centro = self.conversa("centro", em(21, 18, 20))
        self.assertEqual(wa.listar_conversas(loja="espera", limit=1)[0]["id"], centro.pk)
        self.assertEqual(wa.listar_conversas(loja="espera", limit=1, offset=1)[0]["id"], vila.pk)
        contagem = wa.contar_esperando()
        self.assertEqual((contagem["alerta_centro"], contagem["alerta_vila"]), (1, 2))
        config.salvar_tempos_fila({"expediente_compartilhado": True})
        self.assertEqual(wa.listar_conversas(loja="espera", limit=1)[0]["id"], vila.pk)
        self.assertEqual(wa.contar_esperando()["alerta_centro"], 2)

    def test_pausar_apenas_som_mantem_alertas_e_contagem(self):
        self.conversa("vila", em(21, 18, 10))
        config.salvar_tempos_fila({"contar_so_expediente": False, "pausar_lembrete_fora": True})
        totais = wa.contar_esperando()
        self.assertEqual((totais["todas"], totais["alerta_centro"], totais["alerta_vila"]), (1, 1, 1))
        self.assertEqual((totais["som_todas"], totais["som_centro"], totais["som_vila"]), (0, 0, 0))
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 1200)
        config.salvar_tempos_fila({"expediente_compartilhado": True})
        self.assertEqual(wa.contar_esperando()["som_centro"], 1)
        self.agora = em(21, 19)
        self.assertEqual(wa.contar_esperando()["som_todas"], 0)
        self.agora = em(22, 8)
        self.assertEqual(wa.contar_esperando()["som_todas"], 1)

    def test_transferencia_usa_agenda_do_destino_sem_zerar_marco(self):
        c = self.conversa("vila", em(21, 17, 58))
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 120)
        _, erro = wa.transferir_conversa(c.pk, "centro")
        self.assertFalse(erro)
        self.assertEqual(wa.listar_conversas(loja="espera")[0]["espera_seg"], 32 * 60)

    def test_salvar_edicoes_independentes_e_restaurar_padrao(self):
        config.salvar_tempos_fila({"expediente_compartilhado": True})
        config.salvar_tempos_fila({"fila_atencao_min": 2, "fila_apoio_min": 7, "pausar_lembrete_fora": True})
        config.salvar_bot({"bot_ligado": False})
        cfg = config.carregar_bot_leve()
        self.assertTrue(all(cfg[k] for k in config.OPCOES_EXPEDIENTE))
        self.assertEqual(cfg["fila_apoio_min"], 7)
        self.assertFalse(cfg["bot_ligado"])
        for dado in ("sim", 1, None):
            with self.assertRaises(ValueError):
                config.salvar_tempos_fila({"contar_so_expediente": dado})
        config.resetar_bot()
        self.assertFalse(any(config.carregar_bot_leve()[k] for k in config.OPCOES_EXPEDIENTE))

    def test_primeira_resposta_ignora_reacao_recado_e_bot(self):
        c = self.conversa("vila", em(21, 8), em(21, 8, 15))
        for direcao, tipo, quando in (
            ("in", "reaction", em(20, 8)), ("out", "reaction", em(21, 8, 1)),
            ("bot", "", em(21, 8, 2)), ("out", "recado", em(21, 8, 3)),
        ):
            m = Mensagem.objects.create(conversa=c, direcao=direcao, tipo_midia=tipo, texto="Teste")
            Mensagem.objects.filter(pk=m.pk).update(criado_em=quando)
        self.assertEqual(resumo_lojas("hoje")["lojas"][1]["primeira"], "15 min")

    def test_opcao_no_servidor_vale_para_outra_sessao_e_painel(self):
        import json
        from types import SimpleNamespace
        from django.test import RequestFactory
        from produtos import views_atendimento_whatsapp as views

        self.conversa("vila", em(21, 17, 59))
        pedido = RequestFactory().post("/", {"tempos_fila": {"expediente_compartilhado": True}},
                                       content_type="application/json")
        pedido.user = SimpleNamespace(is_authenticated=True)
        pedido.session = {}
        with patch.object(views, "_autor_wa", return_value="Ana"):
            self.assertEqual(views.api_atendimento_whatsapp_bot_salvar(pedido).status_code, 200)

        def ler(view):
            req = RequestFactory().get("/", {"loja": "espera"})
            req.user = SimpleNamespace(is_authenticated=True)
            req.session = {}
            return json.loads(view(req).content)

        with patch.object(views, "serializar_ponte", return_value={}), patch.object(views, "_id_audio_texto", return_value=0):
            estado = ler(views.api_atendimento_whatsapp_estado)
        self.assertTrue(estado["bot"]["contar_so_expediente"])
        self.assertTrue(estado["bot"]["expediente_compartilhado"])
        self.assertEqual(estado["esperando"]["alerta_centro"], 1)
        linha = ler(views.api_atendimento_whatsapp_conversas)["conversas"][0]
        self.assertEqual(linha["espera_seg"], 31 * 60)
        self.assertFalse(linha["tempo_pausado"])
        painel = ler(views.api_atendimento_whatsapp_resumo_lojas)["lojas"][1]
        self.assertEqual((painel["maior_espera"], painel["alerta_30"]), ("31 min", 1))
