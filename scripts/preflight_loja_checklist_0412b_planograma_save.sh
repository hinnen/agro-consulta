#!/usr/bin/env bash
# Confere o corte do planograma (save aba 8) sem enviar à loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
bash "$ROOT/scripts/cutover_loja_checklist_0412b_planograma_save.sh"
