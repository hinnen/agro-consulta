#!/usr/bin/env bash
# Confere kit PREP hotfix NCM cadastro duplicado 16/12 antes de aguarda senha.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
./scripts/cutover_loja_checklist_1612_ncm_dup_cadastro.sh | tee /tmp/prep-1612-ncm-cutover.log
grep -q 'OK: corte' /tmp/prep-1612-ncm-cutover.log
grep -q 'TEST_DJANGO_OK' /tmp/prep-1612-ncm-cutover.log
grep -q 'VERIFY_NFCE_DINHEIRO_OK' /tmp/prep-1612-ncm-cutover.log
[[ -f scripts/prep_patch_checklist_1612_ncm_dup_cadastro.patch ]]
[[ -f docs/ROLLBACK-CHECKLIST-1612-ncm-dup-cadastro.md ]]
[[ -f docs/DEPLOY-PREP-1612-ncm-dup-cadastro.md ]]
echo "PREP_CHECKPOINT_OK"