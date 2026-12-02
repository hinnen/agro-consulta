#!/usr/bin/env bash
# Preflight 02/12b — SEFAZ Root YR Ciência/XML (v27.26.131).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="e7aa4e5e"
VER="27.26.131"
PATCH="$ROOT/scripts/prep_patch_checklist_0212b_sefaz_ssl_root_yr.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0212b_sefaz_ssl_root_yr.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0212b_sefaz_ssl_root_yr.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0212b_sefaz_ssl_root_yr.sh"
VERIFY="$ROOT/scripts/verify_sefaz_ssl_root_yr_path.py"
PY="${ROOT}/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3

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
git grep -q "ISRG-Root-YR.pem" "$SHA" -- produtos/sefaz_ssl_util.py
git grep -q "Root YR" "$SHA" -- produtos/sefaz_ssl_util.py
git cat-file -e "${SHA}:produtos/certs/icpbrasil/ISRG-Root-YR.pem"
"$PY" "$VERIFY"
bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
