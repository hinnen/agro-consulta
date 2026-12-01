#!/usr/bin/env bash
# Preflight 01/12e — Delivery peso tamanhos do cadastro (v27.26.127).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="c5939617"
VER="27.26.127"
PATCH="$ROOT/scripts/prep_patch_checklist_0112e_delivery_emb_peso.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0112e_delivery_emb_peso.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0112e_delivery_emb_peso.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0112e_delivery_emb_peso.sh"
VERIFY="$ROOT/scripts/verify_delivery_emb_peso_path.py"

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
git grep -q "inferir_peso_texto_vinculo" "$SHA" -- produtos/catalogo_delivery_util.py
git grep -q "peCad || peDel" "$SHA" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
"$ROOT/.venv/bin/python" "$VERIFY"
bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
