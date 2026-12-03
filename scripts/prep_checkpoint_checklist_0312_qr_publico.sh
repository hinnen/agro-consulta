#!/usr/bin/env bash
# Checkpoint PREP 03/12 · QR-PUBLICO-BANNER — só confere; não sobe loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
bash scripts/preflight_loja_checklist_0312_qr_publico.sh
.venv/bin/python scripts/verify_qr_publico_path.py 2>/dev/null || python3 scripts/verify_qr_publico_path.py
.venv/bin/python scripts/smoke_qr_publico.py 2>/dev/null | tee /tmp/prep-checkpoint-0312-qr.log || \
  python3 scripts/smoke_qr_publico.py | tee /tmp/prep-checkpoint-0312-qr.log
grep -q SMOKE_OK /tmp/prep-checkpoint-0312-qr.log
READY="$(tr -d '[:space:]' < scripts/prep_ready_0312_qr_publico.sha)"
BASE="$(tr -d '[:space:]' < scripts/prep_ready_0312_qr_publico.base)"
echo "READY_SHA=$READY"
echo "BASE_SHA=$BASE"
echo "PREP_CHECKPOINT_OK · próximo chat: pausar vendas + cutover --exec + frase + senha"
