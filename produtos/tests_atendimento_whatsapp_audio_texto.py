"""Áudio → texto. Sem rede e sem modelo: só a decisão e o texto na conversa."""
from __future__ import annotations

from django.test import SimpleTestCase

from produtos.atendimento_whatsapp_audio_texto import (
    _FALHA,
    _MODELO,
    aparelho,
    deve_transcrever,
    juntar_transcricao,
    opcoes_transcricao,
    pode_iniciar,
    texto_falha,
    transcrever_arquivo,
)


class AudioTextoTests(SimpleTestCase):
    def test_desligado_nao_transcreve(self):
        self.assertFalse(
            deve_transcrever(ligado=False, historico=False, tipo="audio", tem_arquivo=True)
        )

    def test_historico_nao_transcreve(self):
        self.assertFalse(
            deve_transcrever(ligado=True, historico=True, tipo="audio", tem_arquivo=True)
        )

    def test_so_audio_novo(self):
        self.assertFalse(
            deve_transcrever(ligado=True, historico=False, tipo="image", tem_arquivo=True)
        )
        self.assertFalse(
            deve_transcrever(ligado=True, historico=False, tipo="audio", tem_arquivo=False)
        )
        self.assertTrue(
            deve_transcrever(ligado=True, historico=False, tipo="audio", tem_arquivo=True)
        )

    def test_escreve_o_que_foi_falado_e_mantem_se_nao_ouvir(self):
        self.assertEqual(juntar_transcricao("[áudio]", "tem ração no centro"), "tem ração no centro")
        self.assertEqual(juntar_transcricao("legenda", "tem ração"), "legenda\ntem ração")
        self.assertEqual(juntar_transcricao("[áudio]", ""), "[áudio]")

    def test_modelo_do_meio_em_portugues_no_cpu(self):
        self.assertEqual(_MODELO, "medium")
        opcoes = opcoes_transcricao()
        self.assertEqual(opcoes["language"], "pt")
        self.assertEqual(opcoes["task"], "transcribe")
        self.assertIn("Brasil", opcoes["initial_prompt"])
        self.assertEqual(aparelho(), "cpu")

    def test_marca_de_espera_sai_quando_o_texto_chega(self):
        self.assertEqual(juntar_transcricao("Transcrevendo...", "tem ração no centro"), "tem ração no centro")
        self.assertEqual(juntar_transcricao("legenda\nTranscrevendo...", "tem ração"), "legenda\ntem ração")
        self.assertEqual(juntar_transcricao("Transcrevendo...", ""), "[áudio]")

    def test_falha_fica_visivel_e_o_acerto_substitui(self):
        self.assertEqual(texto_falha("[áudio]"), _FALHA)
        self.assertEqual(texto_falha("legenda"), "legenda\n" + _FALHA)
        self.assertEqual(texto_falha(_FALHA), _FALHA)
        self.assertEqual(juntar_transcricao(_FALHA, "tem ração"), "tem ração")
        self.assertEqual(juntar_transcricao("legenda\n" + _FALHA, "tem ração"), "legenda\ntem ração")

    def test_um_por_vez(self):
        self.assertFalse(pode_iniciar(ocupado=True))
        self.assertTrue(pode_iniciar(ocupado=False))

    def test_nao_conta_conexao_nem_abre_sonda(self):
        from produtos import atendimento_whatsapp_audio_texto as mod

        self.assertFalse(hasattr(mod, "_CAP"))
        self.assertFalse(hasattr(mod, "_conexoes_agora"))

    def test_texto_pronto_nao_recarrega_a_conversa(self):
        import inspect

        from produtos.atendimento_whatsapp_audio_texto import _gravar_texto

        self.assertNotIn("_bump_msg_rev", inspect.getsource(_gravar_texto))

    def test_tela_busca_texto_do_audio_sem_remontar(self):
        from pathlib import Path

        raiz = Path(__file__).resolve().parents[1]
        js = (raiz / "produtos/static/produtos/js/atendimento_whatsapp.js").read_text(encoding="utf-8")
        views = (raiz / "produtos/views_atendimento_whatsapp.py").read_text(encoding="utf-8")
        self.assertIn("function idsTextoAudioPendentes()", js)
        self.assertIn("atualizarTextosAudio();", js)
        self.assertNotIn("var ids = Object.keys(girosAudio);", js)
        self.assertNotIn("Object.keys(girosAudio).forEach(por);", js)
        self.assertIn("if (proximo !== convId) limparGirosAudio();", js)
        self.assertIn("|| girosAudio[id]) mostrarGiro(b);", js)
        self.assertIn("function bolhaAudioAtual(mid, antiga)", js)
        self.assertIn("function soltarGiroAudio(mid, antiga)", js)
        self.assertIn("else soltarGiroAudio(mid, bubble);", js)
        self.assertIn("if (id && pedidosAudioVivos[id]) {", js)
        self.assertIn("if (id && pedidosAudioSeq[id] !== seq) return;", js)
        self.assertIn("if (!bubble || !recursosWa.feat_audio_texto) return;", js)
        self.assertIn("if (bolhaTemFala(bubble)) {", js)
        self.assertIn("if (!recursosWa.feat_audio_texto) {", js)
        bloco = js.split("function idsTextoAudioPendentes()", 1)[1].split("function atualizarTextosAudio()", 1)[0]
        self.assertLess(bloco.find("Object.keys(girosAudio)"), bloco.find("if (audioTextoId)"))
        self.assertIn('"audio_texto_id": _id_audio_texto(carregar_bot_leve())', views)

    def test_arquivo_ausente_nao_sai_da_maquina(self):
        self.assertEqual(transcrever_arquivo(""), "")
        self.assertEqual(transcrever_arquivo(r"E:\nao-existe-audio-agro.ogg"), "")
