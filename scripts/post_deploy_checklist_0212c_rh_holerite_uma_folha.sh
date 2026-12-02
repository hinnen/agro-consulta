#!/usr/bin/env bash
# Pós-deploy 02/12c — RH holerite uma folha (sem migrate).
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(dirname "$0")/.."
PY=python3
[[ -x .venv/bin/python ]] && PY=.venv/bin/python
echo "== verify holerite uma folha =="
"$PY" scripts/verify_rh_holerite_uma_folha_path.py
"$PY" scripts/verify_rh_folha_impressao_excel_path.py
grep -q 'class="folha"' rh/templates/rh/fechamento_imprimir.html
! grep -q 'min-height: 148.5mm' rh/templates/rh/fechamento_imprimir.html
echo "POST_DEPLOY_OK (Ctrl+F5 · RH → Imprimir folha · margens Nenhuma · 1 folha)"
