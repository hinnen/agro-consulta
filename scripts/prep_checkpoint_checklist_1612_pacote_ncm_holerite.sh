#!/usr/bin/env bash
# Confere kit PREP pacote NCM + holerite 13º 16/12 antes de aguarda senha.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
chmod +x ./scripts/cutover_loja_checklist_1612_pacote_ncm_holerite.sh
./scripts/cutover_loja_checklist_1612_pacote_ncm_holerite.sh | tee /tmp/prep-1612-ncm-hol-cutover.log
grep -q 'OK: corte' /tmp/prep-1612-ncm-hol-cutover.log
grep -q 'TEST_NCM_DJANGO_OK' /tmp/prep-1612-ncm-hol-cutover.log
grep -qE 'TEST_RH_HOLERITE_OK|TEST_RH_HOLERITE_CLOUD_SKIP' /tmp/prep-1612-ncm-hol-cutover.log
grep -q 'VERIFY_NFCE_DINHEIRO_OK' /tmp/prep-1612-ncm-hol-cutover.log
[[ -f scripts/prep_patch_checklist_1612_pacote_ncm_holerite.patch ]]
[[ -f docs/ROLLBACK-CHECKLIST-1612-pacote-ncm-holerite.md ]]
[[ -f docs/DEPLOY-PREP-1612-pacote-ncm-holerite.md ]]
echo "PREP_CHECKPOINT_OK"