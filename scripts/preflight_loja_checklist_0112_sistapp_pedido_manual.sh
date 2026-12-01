#!/usr/bin/env bash
# Pré-voo do corte 01/12 — só confere. Não mexe na producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
echo "== preflight SISTAPP-PEDIDO-MANUAL =="
.venv/bin/python scripts/verify_sistapp_pedido_manual_path.py
./scripts/cutover_loja_checklist_0112_sistapp_pedido_manual.sh
git fetch origin producao
PROD="$(git rev-parse --short origin/producao)"
echo "producao atual: $PROD (esperado 4fc4e8c6)"
[[ "$PROD" == 4fc4e8c6* ]] || { echo "FAIL base"; exit 2; }
if [[ -f scripts/prep_ready_0112_sistapp_pedido.sha ]]; then
  echo "commit pronto: $(tr -d '[:space:]' < scripts/prep_ready_0112_sistapp_pedido.sha | cut -c1-8)"
fi
echo "PREFLIGHT_OK — na senha (vendas pausadas):"
echo "  AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112_sistapp_pedido_manual.sh --exec"
