#!/usr/bin/env bash
# Pós-deploy NFC-E-AUTO-DINHEIRO — smoke leve (Render shell ou local com .env)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PY="${ROOT}/.venv/bin/python3"
[[ -x "$PY" ]] || PY=python3
"$PY" scripts/verify_nfce_auto_dinheiro_path.py
echo "POST_DEPLOY_OK · conferir Render NFC_E_AUTO_DINHEIRO=false · /api/nfce/status/ sem Dinheiro em formas_auto"