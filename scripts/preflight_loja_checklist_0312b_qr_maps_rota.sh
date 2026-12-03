#!/usr/bin/env bash
# Preflight 03/12b · QR-MAPS-ROTA — só confere, não sobe.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
bash scripts/cutover_loja_checklist_0312b_qr_maps_rota.sh
echo "PREFLIGHT_OK"
