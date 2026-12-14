"""Áudio → texto no próprio PC. O arquivo de áudio não sai da máquina.

O modelo fica em var/wa-audio-modelo (fora do git). Sem esse interruptor, não transcreve.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path

_PLACEHOLDERS = {"", "[áudio]", "[audio]", "[mensagem sem texto]"}
_MODELO = "medium"
_ESPERA = "Transcrevendo..."
_PROMPT_PT = "Português do Brasil."


def deve_transcrever(*, ligado: bool, historico: bool, tipo: str, tem_arquivo: bool) -> bool:
    if not ligado or historico:
        return False
    if (tipo or "").strip().lower() != "audio":
        return False
    return bool(tem_arquivo)


def _sem_espera(texto: str) -> str:
    linhas = [ln for ln in str(texto or "").splitlines() if ln.strip() != _ESPERA]
    return "\n".join(linhas).strip()


def texto_em_espera(texto: str) -> str:
    base = _sem_espera(texto)
    if not base or base.lower() in _PLACEHOLDERS:
        return _ESPERA
    return f"{base}\n{_ESPERA}"


def juntar_transcricao(texto_atual: str, falado: str) -> str:
    dito = " ".join(str(falado or "").split())
    atual = _sem_espera(texto_atual)
    if not dito:
        if not atual or atual.lower() in _PLACEHOLDERS:
            return "[áudio]"
        return atual
    if not atual or atual.lower() in _PLACEHOLDERS:
        return dito
    if dito in atual:
        return atual
    return f"{atual}\n{dito}"


def aparelho() -> str:
    """Processador. Não usa placa de vídeo."""
    return "cpu"


def opcoes_transcricao() -> dict:
    """Português do Brasil. O áudio não sai da máquina."""
    return {
        "language": "pt",
        "task": "transcribe",
        "beam_size": 5,
        "temperature": 0.0,
        "vad_filter": True,
        "condition_on_previous_text": False,
        "initial_prompt": _PROMPT_PT,
        "multilingual": False,
    }


def _raiz_repo() -> Path:
    return Path(__file__).resolve().parents[1]


def _pasta_modelo() -> Path:
    bruto = (os.environ.get("AGRO_WA_AUDIO_MODELO") or "").strip()
    if bruto:
        return Path(bruto)
    return _raiz_repo() / "var" / "wa-audio-modelo"


def _pastas_lib() -> list[Path]:
    raiz = _raiz_repo() / "var"
    return [raiz / "wa-audio-py", raiz / "tmp" / "py314"]


def _modelo_no_disco(pasta: Path, nome: str = "") -> bool:
    nome = (nome or _MODELO).strip()
    if not pasta.is_dir() or not nome:
        return False
    raiz = pasta / f"models--Systran--faster-whisper-{nome}"
    if not raiz.is_dir():
        return False
    for caminho in raiz.rglob("model.bin"):
        if caminho.is_file() and caminho.stat().st_size > 1_000_000:
            return True
    return False


def _audio_para_modelo(caminho: str):
    """Lê o áudio no disco. Não usa a rede."""
    import gc
    import io

    import av
    import numpy as np

    resampler = av.audio.resampler.AudioResampler(format="s16", layout="mono", rate=16000)
    bruto = io.BytesIO()
    dtype = None
    with av.open(caminho, mode="r") as container:
        for frame in container.decode(audio=0):
            if frame is None:
                continue
            resampled = resampler.resample(frame)
            if resampled is None:
                continue
            if not isinstance(resampled, list):
                resampled = [resampled]
            for item in resampled:
                arr = item.to_ndarray()
                dtype = arr.dtype
                bruto.write(arr)
    resto = resampler.resample(None)
    if resto:
        if not isinstance(resto, list):
            resto = [resto]
        for item in resto:
            arr = item.to_ndarray()
            dtype = arr.dtype
            bruto.write(arr)
    del resampler
    gc.collect()
    if dtype is None or bruto.tell() == 0:
        return None
    audio = np.frombuffer(bruto.getbuffer(), dtype=dtype).astype(np.float32) / 32768.0
    return audio


def _transcrever_neste_processo(caminho: str) -> str:
    from faster_whisper import WhisperModel

    pasta = _pasta_modelo()
    pasta.mkdir(parents=True, exist_ok=True)
    audio = _audio_para_modelo(caminho)
    if audio is None or len(audio) == 0:
        return ""
    modelo = WhisperModel(
        _MODELO,
        device=aparelho(),
        compute_type="int8",
        download_root=str(pasta),
        local_files_only=_modelo_no_disco(pasta),
    )
    trechos, _info = modelo.transcribe(audio, **opcoes_transcricao())
    texto = " ".join(str(p.text or "").strip() for p in trechos).strip()
    prompt = _PROMPT_PT.strip()
    if prompt and texto.lower().startswith(prompt.lower()):
        texto = texto[len(prompt):].lstrip(" .:-")
    return texto.strip()


def _python_local() -> list[str] | None:
    py = shutil.which("py")
    if py:
        return [py, "-3.14"]
    return None


def transcrever_arquivo(caminho: str) -> str:
    """Devolve o que foi falado. Arquivo inexistente ou interruptor não entram aqui."""
    if not caminho or not os.path.isfile(caminho):
        return ""
    try:
        import faster_whisper  # noqa: F401
    except ImportError:
        return _transcrever_subprocesso(caminho)
    try:
        return _transcrever_neste_processo(caminho)
    except Exception:
        return ""


def _transcrever_subprocesso(caminho: str) -> str:
    cmd = _python_local()
    if not cmd:
        return ""
    lib = next((p for p in _pastas_lib() if p.is_dir()), None)
    if lib is None:
        return ""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(lib) + os.pathsep + str(_raiz_repo())
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    env["HF_HUB_DISABLE_TELEMETRY"] = "1"
    if _modelo_no_disco(_pasta_modelo()):
        env["HF_HUB_OFFLINE"] = "1"
    env["AGRO_WA_AUDIO_MODELO"] = str(_pasta_modelo())
    try:
        proc = subprocess.run(
            cmd + ["-m", "produtos.atendimento_whatsapp_audio_texto", caminho],
            cwd=str(_raiz_repo()),
            env=env,
            capture_output=True,
            timeout=300,
            check=False,
        )
    except Exception:
        return ""
    if proc.returncode != 0:
        return ""
    return proc.stdout.decode("utf-8", errors="replace").strip()


def _gravar_texto(msg, novo: str) -> None:
    from produtos.atendimento_whatsapp_util import TEXTO_MAX, _bump_msg_rev, _preview
    from produtos.models import WhatsAppMensagemAgro

    novo = (novo or "")[:TEXTO_MAX]
    if novo == (msg.texto or "").strip():
        return
    msg.texto = novo
    msg.save(update_fields=["texto"])
    conv = msg.conversa
    mais_nova = WhatsAppMensagemAgro.objects.filter(conversa=conv, id__gt=msg.id, apagada=False).exists()
    if not mais_nova:
        conv.ultima_preview = _preview(novo)
        conv.save(update_fields=["ultima_preview"])
    _bump_msg_rev(conv)


def _marcar_espera(msg_id: int) -> None:
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.atendimento_whatsapp_recursos import recurso_on
    from produtos.models import WhatsAppMensagemAgro

    msg = WhatsAppMensagemAgro.objects.filter(pk=int(msg_id)).select_related("conversa").first()
    if msg is None:
        return
    arquivo = getattr(msg, "arquivo", None)
    nome = getattr(arquivo, "name", "") if arquivo else ""
    if not deve_transcrever(
        ligado=recurso_on(carregar_bot(), "feat_audio_texto"),
        historico=False,
        tipo=msg.tipo_midia,
        tem_arquivo=bool(nome),
    ):
        return
    _gravar_texto(msg, texto_em_espera(msg.texto))


def agendar_transcricao(msg_id: int) -> None:
    from django.db import transaction

    _marcar_espera(int(msg_id))

    def _vai() -> None:
        try:
            aplicar_transcricao(int(msg_id))
        except Exception:
            return

    transaction.on_commit(lambda: threading.Thread(target=_vai, daemon=True).start())


def aplicar_transcricao(msg_id: int) -> str:
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.atendimento_whatsapp_recursos import recurso_on
    from produtos.models import WhatsAppMensagemAgro

    msg = WhatsAppMensagemAgro.objects.filter(pk=int(msg_id)).select_related("conversa").first()
    if msg is None:
        return ""
    arquivo = getattr(msg, "arquivo", None)
    nome = getattr(arquivo, "name", "") if arquivo else ""
    if not deve_transcrever(
        ligado=recurso_on(carregar_bot(), "feat_audio_texto"),
        historico=False,
        tipo=msg.tipo_midia,
        tem_arquivo=bool(nome),
    ):
        if _ESPERA in (msg.texto or ""):
            _gravar_texto(msg, juntar_transcricao(msg.texto, ""))
        return ""
    try:
        caminho = arquivo.path
    except Exception:
        _gravar_texto(msg, juntar_transcricao(msg.texto, ""))
        return ""
    if _ESPERA not in (msg.texto or ""):
        _gravar_texto(msg, texto_em_espera(msg.texto))
        msg.refresh_from_db(fields=["texto"])
    falado = transcrever_arquivo(caminho)
    novo = juntar_transcricao(msg.texto, falado)
    if novo == (msg.texto or "").strip():
        return ""
    _gravar_texto(msg, novo)
    return novo if falado else ""


def transcrever_mensagem(msg_id: int = 0, conversa_id: int = 0) -> tuple[str, str]:
    from produtos.models import WhatsAppMensagemAgro

    msg = None
    if msg_id:
        msg = WhatsAppMensagemAgro.objects.filter(pk=int(msg_id), tipo_midia="audio").first()
    elif conversa_id:
        msg = (
            WhatsAppMensagemAgro.objects.filter(conversa_id=int(conversa_id), tipo_midia="audio", apagada=False)
            .order_by("-id")
            .first()
        )
    if msg is None:
        return "", "Não achei áudio nesta conversa."
    texto = aplicar_transcricao(msg.pk)
    if not texto:
        return "", "Não deu para ouvir este áudio neste PC."
    return texto, ""


def _main() -> int:
    if len(sys.argv) < 2:
        return 2
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    texto = ""
    try:
        texto = _transcrever_neste_processo(sys.argv[1])
    except Exception:
        return 1
    sys.stdout.write(texto)
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
