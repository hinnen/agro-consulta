#!/usr/bin/env bash
# Preflight 03/12 · QR-PUBLICO-BANNER — só confere, não sobe.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
bash scripts/cutover_loja_checklist_0312_qr_publico.sh
echo "PREFLIGHT_OK"
