"""Áudio → texto. Sem rede e sem modelo: só a decisão e o texto na conversa."""
from __future__ import annotations

from django.test import SimpleTestCase

from produtos.atendimento_whatsapp_audio_texto import (
    _MODELO,
    aparelho,
    deve_transcrever,
    juntar_transcricao,
    opcoes_transcricao,
    texto_em_espera,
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

    def test_enquanto_transcreve_mostra_a_espera_e_depois_some(self):
        self.assertEqual(texto_em_espera("[áudio]"), "Transcrevendo...")
        self.assertEqual(texto_em_espera("legenda"), "legenda\nTranscrevendo...")
        self.assertEqual(juntar_transcricao("Transcrevendo...", "tem ração no centro"), "tem ração no centro")
        self.assertEqual(juntar_transcricao("legenda\nTranscrevendo...", "tem ração"), "legenda\ntem ração")
        self.assertEqual(juntar_transcricao("Transcrevendo...", ""), "[áudio]")

    def test_arquivo_ausente_nao_sai_da_maquina(self):
        self.assertEqual(transcrever_arquivo(""), "")
        self.assertEqual(transcrever_arquivo(r"E:\nao-existe-audio-agro.ogg"), "")
