#!/usr/bin/env bash
# Preflight 02/12c — RH holerite uma folha (v27.26.132).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="e7aa4e5e"
VER="27.26.132"
PATCH="$ROOT/scripts/prep_patch_checklist_0212c_rh_holerite_uma_folha.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0212c_rh_holerite_uma_folha.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0212c_rh_holerite_uma_folha.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0212c_rh_holerite_uma_folha.sh"
VERIFY="$ROOT/scripts/verify_rh_holerite_uma_folha_path.py"
VERIFY_OLD="$ROOT/scripts/verify_rh_folha_impressao_excel_path.py"
PY="${ROOT}/.venv/bin/python"
[[ -x "$PY" ]] || PY="python3"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
echo "producao=${PROD:0:8}"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: tip loja mudou"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch"; exit 2; }
[[ -f "$CUTOVER" ]] || { echo "FAIL: cutover"; exit 2; }
[[ -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: ready sha/base"; exit 2; }
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
SHA="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
[[ "$BASE" == "$PROD" ]] || { echo "FAIL: base ready ($BASE) != producao ($PROD)"; exit 2; }
git cat-file -e "${SHA}^{commit}"
[[ "$(git rev-parse "${SHA}^")" == "$PROD" ]]
[[ "$(git show "${SHA}:VERSION")" == "$VER" ]]
git grep -q 'class="folha"' "$SHA" -- rh/templates/rh/fechamento_imprimir.html
git grep -q 'height: 297mm' "$SHA" -- rh/templates/rh/fechamento_imprimir.html
! git grep -q 'min-height: 148.5mm' "$SHA" -- rh/templates/rh/fechamento_imprimir.html
"$PY" "$VERIFY"
"$PY" "$VERIFY_OLD"
bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
