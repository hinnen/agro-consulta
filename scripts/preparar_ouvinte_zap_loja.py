"""Prepara o ouvinte da transcrição no Zap da loja.

Usa o Python da pasta `.venv`, o mesmo da porta 8000.
Não chama `run_zap_teste.py`. Não sobe o ensaio. Não manda mensagem.
"""
from __future__ import annotations

import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
PY_LOJA = BASE / ".venv" / "Scripts" / "python.exe"
MODELO = BASE / "var" / "wa-audio-modelo"


def _modelo_ok() -> bool:
    raiz = MODELO / "models--Systran--faster-whisper-medium"
    if not raiz.is_dir():
        return False
    for caminho in raiz.rglob("model.bin"):
        if caminho.is_file() and caminho.stat().st_size > 1_000_000:
            return True
    return False


def _python_loja_abre() -> bool:
    if not PY_LOJA.is_file():
        return False
    probe = subprocess.run(
        [str(PY_LOJA), "-c", "import sys"],
        cwd=str(BASE),
        capture_output=True,
        text=True,
    )
    return probe.returncode == 0


def main() -> int:
    if BASE.drive.upper() == "E:" or "zap teste" in str(BASE).lower():
        print("Este passo é da loja. Não rode no ensaio.")
        return 1
    if not _python_loja_abre():
        print("Falta o Python da loja em .venv. Não usei o ensaio.")
        return 1
    probe = subprocess.run(
        [str(PY_LOJA), "-c", "import faster_whisper"],
        cwd=str(BASE),
        capture_output=True,
        text=True,
    )
    if probe.returncode != 0:
        print("Instalando o ouvinte no Python da loja...")
        inst = subprocess.run(
            [str(PY_LOJA), "-m", "pip", "install", "faster-whisper"],
            cwd=str(BASE),
        )
        if inst.returncode != 0:
            print("Não instalou o ouvinte.")
            return 1
    if not _modelo_ok():
        print("Baixando o modelo da transcrição...")
        MODELO.mkdir(parents=True, exist_ok=True)
        baixa = subprocess.run(
            [
                str(PY_LOJA),
                "-c",
                "from faster_whisper import WhisperModel; "
                f"WhisperModel('medium', device='cpu', compute_type='int8', download_root=r'{MODELO}')",
            ],
            cwd=str(BASE),
        )
        if baixa.returncode != 0 or not _modelo_ok():
            print("Não baixou o modelo.")
            return 1
    print("Ouvinte da loja pronto.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
