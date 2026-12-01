#!/usr/bin/env bash
# Pré-voo do lote 01/12d — só confere. Não mexe na producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
echo "== preflight LOTE 01/12d Pedido UX + Delivery =="
.venv/bin/python scripts/verify_sistapp_pedido_ux_path.py
.venv/bin/python scripts/verify_delivery_emb_busca_path.py
.venv/bin/python scripts/verify_lote_0112d_pedido_ux_delivery_path.py
./scripts/cutover_loja_checklist_0112d_lote_pedido_ux_delivery.sh
git fetch origin producao
PROD="$(git rev-parse --short origin/producao)"
echo "producao atual: $PROD (esperado 7f24d5b3)"
[[ "$PROD" == 7f24d5b3* ]] || { echo "FAIL base"; exit 2; }
if [[ -f scripts/prep_ready_0112d_lote_pedido_ux_delivery.sha ]]; then
  echo "commit pronto lote: $(tr -d '[:space:]' < scripts/prep_ready_0112d_lote_pedido_ux_delivery.sha | cut -c1-8)"
fi
echo "PREFLIGHT_OK — na senha (vendas pausadas), UM push:"
echo "  AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112d_lote_pedido_ux_delivery.sh --exec"
