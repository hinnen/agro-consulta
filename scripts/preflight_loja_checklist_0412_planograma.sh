#!/usr/bin/env bash
# Confere o corte do planograma sem enviar à loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
bash "$ROOT/scripts/cutover_loja_checklist_0412_planograma.sh"
