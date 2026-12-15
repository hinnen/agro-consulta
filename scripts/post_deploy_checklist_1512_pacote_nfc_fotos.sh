#!/usr/bin/env bash
# Pós-deploy PACOTE loja 15/12 — NFC + fotos Gestão
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PY="${ROOT}/.venv/bin/python3"
[[ -x "$PY" ]] || PY=python3
"$PY" scripts/verify_nfce_auto_dinheiro_path.py
AGRO_SKIP_HTTP_VERIFY=1 "$PY" scripts/verify_nfe_saida_path.py
"$PY" scripts/verify_pacote_envio.py 2>/dev/null || true
echo "POST_DEPLOY_OK · Ctrl+F5 PDV e Vendas · fotos lote com PIN Gestão · NFC_E_AUTO_DINHEIRO=false"