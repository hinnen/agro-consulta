#!/usr/bin/env bash
# Confere kit PREP pacote unificado 16/12 antes de aguarda senha.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
./scripts/cutover_loja_checklist_1612_pacote_unificado.sh | tee /tmp/prep-1612-uni-cutover.log
grep -q 'OK: corte' /tmp/prep-1612-uni-cutover.log
[[ -f scripts/prep_patch_checklist_1612_pacote_unificado.patch ]]
[[ -f docs/ROLLBACK-CHECKLIST-1612-pacote-unificado.md ]]
[[ -f docs/DEPLOY-PREP-1612-pacote-unificado.md ]]
echo "PREP_CHECKPOINT_OK"