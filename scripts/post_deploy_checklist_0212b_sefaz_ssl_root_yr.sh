#!/usr/bin/env bash
# Pós-deploy 02/12b — SEFAZ Root YR. Sem migrate.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
VER="27.26.131"
test -f produtos/certs/icpbrasil/ISRG-Root-YR.pem
grep -q "ISRG-Root-YR.pem" produtos/sefaz_ssl_util.py
grep -q "Root YR" produtos/sefaz_ssl_util.py
[[ "$(tr -d '[:space:]' < VERSION)" == "$VER" ]] || echo "WARN: VERSION local != $VER (ok no Render se tip certo)"
if [[ -x "$ROOT/.venv/bin/python" ]]; then
  "$ROOT/.venv/bin/python" "$ROOT/scripts/verify_sefaz_ssl_root_yr_path.py"
fi
echo "POST_DEPLOY_OK SEFAZ-SSL-ROOT-YR v$VER · Ctrl+F5 → Dar ciência e buscar XML"
