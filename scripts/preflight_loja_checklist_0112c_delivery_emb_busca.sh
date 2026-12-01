#!/usr/bin/env bash
# Pré-voo do corte 01/12c — só confere. Não mexe na producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
echo "== preflight DELIVERY-EMB-BUSCA =="
.venv/bin/python scripts/verify_delivery_emb_busca_path.py
./scripts/cutover_loja_checklist_0112c_delivery_emb_busca.sh
git fetch origin producao
PROD="$(git rev-parse --short origin/producao)"
echo "producao atual: $PROD (esperado 7f24d5b3)"
[[ "$PROD" == 7f24d5b3* ]] || { echo "FAIL base"; exit 2; }
if [[ -f scripts/prep_ready_0112c_delivery_emb_busca.sha ]]; then
  echo "commit pronto: $(tr -d '[:space:]' < scripts/prep_ready_0112c_delivery_emb_busca.sha | cut -c1-8)"
fi
echo "PREFLIGHT_OK — na senha (vendas pausadas):"
echo "  AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112c_delivery_emb_busca.sh --exec"
