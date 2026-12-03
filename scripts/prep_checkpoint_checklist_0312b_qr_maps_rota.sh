#!/usr/bin/env bash
# Checkpoint PREP 03/12b · QR-MAPS-ROTA — só confere; não sobe loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
bash scripts/preflight_loja_checklist_0312b_qr_maps_rota.sh
.venv/bin/python scripts/verify_qr_publico_path.py 2>/dev/null || python3 scripts/verify_qr_publico_path.py
.venv/bin/python scripts/smoke_qr_publico.py 2>/dev/null | tee /tmp/prep-checkpoint-0312b-qr-maps.log || \
  python3 scripts/smoke_qr_publico.py | tee /tmp/prep-checkpoint-0312b-qr-maps.log
grep -q SMOKE_OK /tmp/prep-checkpoint-0312b-qr-maps.log
READY="$(tr -d '[:space:]' < scripts/prep_ready_0312b_qr_maps_rota.sha)"
BASE="$(tr -d '[:space:]' < scripts/prep_ready_0312b_qr_maps_rota.base)"
echo "READY_SHA=$READY"
echo "BASE_SHA=$BASE"
echo "PREP_CHECKPOINT_OK · próximo chat: pausar vendas + cutover --exec + frase + senha"
