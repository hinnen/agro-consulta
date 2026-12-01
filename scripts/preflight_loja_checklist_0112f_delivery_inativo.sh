#!/usr/bin/env bash
# Preflight 01/12f — Delivery esconde cadastro inativo (v27.26.128).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="e7aa4e5e"
VER="27.26.128"
PATCH="$ROOT/scripts/prep_patch_checklist_0112f_delivery_inativo.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0112f_delivery_inativo.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0112f_delivery_inativo.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0112f_delivery_inativo.sh"
VERIFY="$ROOT/scripts/verify_delivery_inativo_path.py"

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
git grep -q "cadastro_permite_vitrine_delivery" "$SHA" -- produtos/catalogo_delivery_util.py
git grep -q "Cadastro inativo: desliga Delivery" "$SHA" -- produtos/views.py
"$ROOT/.venv/bin/python" "$VERIFY"
bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
