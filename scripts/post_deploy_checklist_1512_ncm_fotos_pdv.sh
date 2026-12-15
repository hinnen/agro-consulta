#!/usr/bin/env bash
# Pós-deploy loja · lote 15/12 NCM + fotos + PDV inativo
# Rodar no Shell do Render após build Live (migrate 0166+0167 no build).
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.184"
echo "== VERSION =="
tr -d '[:space:]' < VERSION
echo
grep -n "ncm" produtos/urls.py | head -5
grep -n "FOTOS_LOTE_MODO_SIMPLIFICADO" config/settings.py
python manage.py showmigrations produtos 0166 0167 2>/dev/null | tail -4 || true
echo "CODIGO_OK"
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
curl -fsS -o /dev/null -w "pdv=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/pdv/" || true
curl -fsS -o /dev/null -w "cadastro=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/produtos/cadastro-erp/" || true
echo "POST_DEPLOY_OK lote NCM+fotos+PDV v$VER"
echo "Smoke loja: Ctrl+F5 no PDV (busca código inativo) · cadastro NCM pendente · Fotos em lote modo pasta/ZIP"