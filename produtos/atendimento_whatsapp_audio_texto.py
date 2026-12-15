"""Áudio → texto no próprio PC. O arquivo de áudio não sai da máquina.

O modelo fica em var/wa-audio-modelo (fora do git). Sem o interruptor, não transcreve.
Um áudio por vez, fora do pedido que gravou a mensagem. Não segura conexão durante o Whisper.
Se o banco já está no teto, desiste — não enfileira.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path

_PLACEHOLDERS = {"", "[áudio]", "[audio]", "[mensagem sem texto]"}
_MODELO = "medium"
_ESPERA = "Transcrevendo..."
_FALHA = "Não deu pra transcrever. Tenta de novo mais tarde."
_PROMPT_PT = "Português do Brasil."
_CAP = 4
_FALHAS_MAX = 8

_trabalho = threading.Lock()
_falha_lock = threading.Lock()
_falhas: set[int] = set()
_falha_viva = False
_proc_lock = threading.Lock()
_proc: subprocess.Popen | None = None
_grava_lock = threading.Lock()
_estado_lock = threading.Lock()
_geracao = 0
_em_curso = 0
_prontos: set[int] = set()
_abandonados: dict[int, float] = {}


def deve_transcrever(*, ligado: bool, historico: bool, tipo: str, tem_arquivo: bool) -> bool:
    if not ligado or historico:
        return False
    if (tipo or "").strip().lower() != "audio":
        return False
    return bool(tem_arquivo)


def _sem_marcadores(texto: str) -> str:
    linhas = []
    for ln in str(texto or "").splitlines():
        s = ln.strip()
        if s == _ESPERA or s == _FALHA:
            continue
        linhas.append(ln)
    return "\n".join(linhas).strip()


def tem_fala(texto: str) -> bool:
    base = _sem_marcadores(texto)
    return bool(base) and base.lower() not in _PLACEHOLDERS


def texto_falha(texto_atual: str) -> str:
    base = _sem_marcadores(texto_atual)
    if not base or base.lower() in _PLACEHOLDERS:
        return _FALHA
    return f"{base}\n{_FALHA}"


def pode_iniciar(*, ocupado: bool, conexoes: int, cap: int = _CAP) -> bool:
    """`conexoes` é quantas já estão abertas, sem contar esta decisão."""
    if ocupado:
        return False
    try:
        n = int(conexoes)
        teto = int(cap)
    except (TypeError, ValueError):
        return False
    if teto < 1:
        return False
    return n < teto


def juntar_transcricao(texto_atual: str, falado: str) -> str:
    dito = " ".join(str(falado or "").split())
    atual = _sem_marcadores(texto_atual)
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


def _geracao_atual() -> int:
    with _estado_lock:
        return _geracao


def id_em_curso() -> int:
    with _estado_lock:
        return int(_em_curso or 0)


def abandonados_entre(ids: list[int]) -> list[int]:
    with _estado_lock:
        return [int(i) for i in ids if int(i) in _abandonados]


def _lembrar_abandonado(msg_id: int) -> None:
    with _estado_lock:
        _abandonados[int(msg_id)] = time.monotonic()
        while len(_abandonados) > 40:
            velho = min(_abandonados, key=_abandonados.get)
            _abandonados.pop(velho, None)


def _esquecer_abandonado(msg_id: int) -> None:
    with _estado_lock:
        _abandonados.pop(int(msg_id), None)


def _set_em_curso(msg_id: int) -> None:
    global _em_curso
    with _estado_lock:
        _em_curso = int(msg_id)


def _limpar_em_curso(msg_id: int) -> None:
    global _em_curso
    with _estado_lock:
        if _em_curso == int(msg_id):
            _em_curso = 0


def pedir_parada() -> None:
    """O interruptor saiu. Para o Whisper e tira o giro. Não grava erro."""
    global _geracao, _em_curso
    with _estado_lock:
        _geracao += 1
        _em_curso = 0
        _abandonados.clear()
    with _proc_lock:
        proc = _proc
    if proc is not None and proc.poll() is None:
        try:
            proc.kill()
        except Exception:
            pass


def _gravar_texto(msg, novo: str) -> None:
    from produtos.atendimento_whatsapp_util import TEXTO_MAX, _preview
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


def _conexoes_agora() -> int | None:
    """Quantas conexões de cliente já existem, sem contar esta consulta. None se não deu para olhar."""
    from django.conf import settings

    db = settings.DATABASES.get("default") or {}
    engine = str(db.get("ENGINE") or "")
    if "sqlite" in engine:
        return 0
    if "postgres" not in engine:
        return None
    try:
        import psycopg
    except ImportError:
        return None
    kwargs = {
        "dbname": db.get("NAME") or "",
        "connect_timeout": 1,
    }
    user = db.get("USER") or ""
    password = db.get("PASSWORD") or ""
    host = db.get("HOST") or ""
    port = db.get("PORT") or ""
    if user:
        kwargs["user"] = user
    if password:
        kwargs["password"] = password
    if host:
        kwargs["host"] = host
    if port:
        kwargs["port"] = port
    conn = None
    try:
        conn = psycopg.connect(**kwargs)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = 250")
            cur.execute(
                """
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND backend_type = 'client backend'
                """
            )
            row = cur.fetchone()
        return int(row[0]) if row else None
    except Exception:
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


@contextmanager
def _banco_liberado():
    """Uma conexão curta, se ainda cabe no teto. Fecha ao sair."""
    from django.db import close_old_connections, connection

    close_old_connections()
    n = _conexoes_agora()
    if n is None or not pode_iniciar(ocupado=False, conexoes=n):
        yield False
        return
    try:
        connection.ensure_connection()
        if connection.vendor == "postgresql":
            with connection.cursor() as cur:
                cur.execute("SET statement_timeout = 400")
                cur.execute("SET lock_timeout = 250")
        yield True
    finally:
        connection.close()
        close_old_connections()


def _interruptor_ligado() -> bool:
    from produtos.atendimento_whatsapp_bot_config import carregar_bot
    from produtos.atendimento_whatsapp_recursos import recurso_on

    return bool(recurso_on(carregar_bot(), "feat_audio_texto"))


def _ler_audio(msg_id: int) -> tuple[str, str] | None:
    """('pular', motivo) ou ('ir', caminho). None se a mensagem sumiu."""
    from produtos.models import WhatsAppMensagemAgro

    msg = WhatsAppMensagemAgro.objects.filter(pk=int(msg_id)).first()
    if msg is None:
        return None
    if not _interruptor_ligado():
        return ("pular", "desligado")
    arquivo = getattr(msg, "arquivo", None)
    nome = getattr(arquivo, "name", "") if arquivo else ""
    if (msg.tipo_midia or "").strip().lower() != "audio":
        return ("pular", "nao_audio")
    if not nome:
        return ("pular", "sem_arquivo")
    try:
        caminho = arquivo.path
    except Exception:
        return ("pular", "sem_arquivo")
    if not caminho or not os.path.isfile(caminho):
        return ("pular", "sem_arquivo")
    return ("ir", caminho)


def _matar_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.kill()
    except Exception:
        pass
    try:
        proc.wait(timeout=2)
    except Exception:
        pass


def _ouvir(caminho: str, geracao: int) -> str | None:
    """None se o interruptor desligou no meio. Texto vazio se não ouviu."""
    if _geracao_atual() != geracao:
        return None
    cmd = _python_local()
    lib = next((p for p in _pastas_lib() if p.is_dir()), None)
    if not cmd or lib is None:
        if _geracao_atual() != geracao:
            return None
        try:
            return _transcrever_neste_processo(caminho)
        except Exception:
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
    flags = {}
    if sys.platform == "win32":
        flags["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        proc = subprocess.Popen(
            cmd + ["-m", "produtos.atendimento_whatsapp_audio_texto", caminho],
            cwd=str(_raiz_repo()),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            **flags,
        )
    except Exception:
        return ""
    with _proc_lock:
        global _proc
        if _geracao_atual() != geracao:
            _matar_proc(proc)
            return None
        _proc = proc
    prazo = time.monotonic() + 300
    try:
        while proc.poll() is None:
            if _geracao_atual() != geracao or time.monotonic() > prazo:
                _matar_proc(proc)
                return None if _geracao_atual() != geracao else ""
            try:
                proc.wait(timeout=0.3)
            except subprocess.TimeoutExpired:
                continue
    finally:
        with _proc_lock:
            if _proc is proc:
                _proc = None
    if _geracao_atual() != geracao:
        return None
    if proc.returncode != 0:
        return ""
    bruto = b""
    if proc.stdout is not None:
        try:
            bruto = proc.stdout.read()
        except Exception:
            bruto = b""
    return bruto.decode("utf-8", errors="replace").strip()


def _gravar_falha_ou_texto(msg_id: int, falado: str | None, geracao: int | None = None) -> str:
    """'ok', 'falha', 'parado', 'desligado' ou 'apertado'. Fecha o banco ao sair."""
    from produtos.models import WhatsAppMensagemAgro

    if falado is None:
        return "parado"
    if geracao is not None and _geracao_atual() != geracao:
        return "parado"
    try:
        with _grava_lock:
            if not falado and int(msg_id) in _prontos:
                return "ok"
            with _banco_liberado() as livre:
                if not livre:
                    return "apertado"
                if not _interruptor_ligado():
                    return "desligado"
                if geracao is not None and _geracao_atual() != geracao:
                    return "parado"
                msg = WhatsAppMensagemAgro.objects.filter(pk=int(msg_id)).select_related("conversa").first()
                if msg is None:
                    return "parado"
                if falado:
                    _prontos.add(int(msg_id))
                    if len(_prontos) > 80:
                        _prontos.clear()
                        _prontos.add(int(msg_id))
                    _esquecer_abandonado(msg_id)
                    _gravar_texto(msg, juntar_transcricao(msg.texto, falado))
                    return "ok"
                if int(msg_id) in _prontos:
                    return "ok"
                _gravar_texto(msg, texto_falha(msg.texto))
                return "falha"
    except Exception:
        return "apertado"


def _executar(msg_id: int, geracao: int) -> None:
    from django.db import close_old_connections

    close_old_connections()
    try:
        if _geracao_atual() != geracao:
            return
        _set_em_curso(msg_id)
        with _falha_lock:
            _falhas.discard(int(msg_id))
        try:
            with _banco_liberado() as livre:
                if not livre:
                    resultado = ("pular", "apertado")
                else:
                    lido = _ler_audio(msg_id)
                    if lido is None:
                        return
                    resultado = lido
        except Exception:
            resultado = ("pular", "apertado")
        if resultado[0] != "ir":
            motivo = resultado[1] if len(resultado) > 1 else "apertado"
            if motivo in ("desligado", "nao_audio"):
                return
            _limpar_em_curso(msg_id)
            _lembrar_abandonado(msg_id)
            if motivo == "apertado":
                _pedir_falha(msg_id)
            else:
                _gravar_falha_ou_texto(msg_id, "", geracao)
            return
        caminho = resultado[1]
        falado = _ouvir(caminho, geracao)
        if falado is None or _geracao_atual() != geracao:
            return
        fim = _gravar_falha_ou_texto(msg_id, falado, geracao)
        if fim in ("falha", "apertado"):
            _lembrar_abandonado(msg_id)
        elif fim == "ok":
            _esquecer_abandonado(msg_id)
    finally:
        _limpar_em_curso(msg_id)
        close_old_connections()


def _escrever_falhas() -> None:
    global _falha_viva
    from django.db import close_old_connections

    try:
        while True:
            with _falha_lock:
                if not _falhas:
                    _falha_viva = False
                    return
                mid = _falhas.pop()
            if id_em_curso() == mid or mid in _prontos:
                continue
            fim = _gravar_falha_ou_texto(mid, "")
            if fim == "apertado":
                with _falha_lock:
                    _falhas.clear()
                    _falha_viva = False
                return
            if fim == "falha":
                _lembrar_abandonado(mid)
            close_old_connections()
    except Exception:
        with _falha_lock:
            _falhas.clear()
            _falha_viva = False
        close_old_connections()


def _pedir_falha(msg_id: int) -> None:
    global _falha_viva
    mid = int(msg_id)
    if mid <= 0 or mid in _prontos:
        return
    _lembrar_abandonado(mid)
    with _falha_lock:
        if len(_falhas) >= _FALHAS_MAX and mid not in _falhas:
            return
        _falhas.add(mid)
        if _falha_viva:
            return
        _falha_viva = True
    threading.Thread(target=_escrever_falhas, daemon=True).start()


def _vai(msg_id: int) -> None:
    from django.db import close_old_connections

    if not _trabalho.acquire(blocking=False):
        _pedir_falha(msg_id)
        return
    geracao = _geracao_atual()
    try:
        _executar(int(msg_id), geracao)
    except Exception:
        _lembrar_abandonado(int(msg_id))
        _pedir_falha(int(msg_id))
    finally:
        _trabalho.release()
        close_old_connections()


def agendar_transcricao(msg_id: int) -> str:
    """Não abre o banco. 'ok' se este áudio entrou. 'ocupado' se já tem outro — esse fica pra depois."""
    from django.db import transaction

    mid = int(msg_id or 0)
    if mid <= 0:
        return "ocupado"
    if _trabalho.locked():
        _pedir_falha(mid)
        return "ocupado"

    def _solta() -> None:
        threading.Thread(target=_vai, args=(mid,), daemon=True).start()

    transaction.on_commit(_solta)
    return "ok"


def transcrever_mensagem(msg_id: int = 0, conversa_id: int = 0) -> tuple[str, str]:
    mid = int(msg_id or 0)
    if mid <= 0:
        return "", "Não achei áudio nesta conversa."
    estado = agendar_transcricao(mid)
    if estado == "ocupado":
        return _FALHA, ""
    return "", ""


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
