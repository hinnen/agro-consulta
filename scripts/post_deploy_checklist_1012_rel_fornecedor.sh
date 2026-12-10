#!/usr/bin/env bash
# Pós-deploy loja · relatórios por fornecedor · sem migrate
# Rodar no Shell do Render logo após o build Live.
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.167"
echo "== VERSION =="
tr -d '[:space:]' < VERSION
echo
grep -n "relatorios/vendas-fornecedor/" produtos/urls.py
grep -n "filtros_fornecedor_request" produtos/relatorios_vendas_util.py >/dev/null
echo "CODIGO_OK"
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
curl -fsS -o /dev/null -w "mais-vendidos=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/relatorios/mais-vendidos/" || true
curl -fsS -o /dev/null -w "vendas-fornecedor=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/relatorios/vendas-fornecedor/" || true
curl -fsS -o /dev/null -w "vendas-grupo=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/relatorios/vendas-grupo/" || true
echo "POST_DEPLOY_OK relatórios por fornecedor v$VER"
echo "Smoke: Ctrl+F5 Central de Relatórios · badge v$VER · PDV como estava"
