#!/usr/bin/env bash
# Corte 03/12b · QR-MAPS-ROTA · v27.26.142 · sem migrate
# Em cima da loja v27.26.139 @ 64535d10. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="64535d10"
VER="27.26.142"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0312b_qr_maps_rota.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0312b_qr_maps_rota.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0312b_qr_maps_rota.base"
PREP_TAG="prep-0312b-qr-maps-rota-v2726142"
WT="${TMPDIR:-/tmp}/agro-cutover-0312b-qr-maps-$$"

git fetch origin producao
git fetch origin "refs/tags/${PREP_TAG}:refs/tags/${PREP_TAG}" 2>/dev/null || true
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch ausente"; exit 2; }

READY_SHA=""
if [[ -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]]; then
  BASE_GRAVADA="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
  SHA_GRAVADA="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
  if [[ "$BASE_GRAVADA" == "$PROD" ]] && git cat-file -e "${SHA_GRAVADA}^{commit}" 2>/dev/null; then
    READY_SHA="$SHA_GRAVADA"
  fi
fi
if [[ -z "$READY_SHA" ]] && git rev-parse -q --verify "refs/tags/${PREP_TAG}^{commit}" >/dev/null 2>&1; then
  TAG_SHA="$(git rev-parse "refs/tags/${PREP_TAG}^{commit}")"
  TAG_PARENT="$(git rev-parse "${TAG_SHA}^")"
  if [[ "$TAG_PARENT" == "$PROD" ]]; then
    READY_SHA="$TAG_SHA"
  fi
fi

if [[ -n "$READY_SHA" ]]; then
  NOVO="$READY_SHA"
  echo "OK: commit pronto reutilizado ${NOVO:0:8} (base ${PROD:0:8})"
else
  rm -rf "$WT"
  git worktree add --detach "$WT" "$PROD"
  cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
  trap cleanup EXIT
  git -C "$WT" apply --binary "$PATCH"
  printf '%s\n' "$VER" > "$WT/VERSION"
  grep -q "Gm Agro Mais" "$WT/produtos/qr_publico_util.py"
  grep -q "maps/dir/" "$WT/produtos/qr_publico_util.py"
  grep -q "dir_action=navigate" "$WT/produtos/qr_publico_util.py"
  grep -q "13FdGDm6SGBfsto19" "$WT/produtos/qr_publico_util.py"
  git -C "$WT" add -A
  git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
    commit -m "prep(loja): v${VER} QR-MAPS-ROTA Como chegar → Gm Agro Mais"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  trap - EXIT
  cleanup
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION")" == "$VER" ]]
git grep -q "Gm Agro Mais" "$NOVO" -- produtos/qr_publico_util.py
git grep -q "maps/dir/" "$NOVO" -- produtos/qr_publico_util.py
git grep -q "dir_action=navigate" "$NOVO" -- produtos/qr_publico_util.py
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · sem migrate"

PY=python3
[[ -x .venv/bin/python ]] && PY=.venv/bin/python
"$PY" scripts/verify_qr_publico_path.py | tee /tmp/cutover-0312b-qr-maps.log
grep -q VERIFY_OK /tmp/cutover-0312b-qr-maps.log

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase+senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Shell Render: bash scripts/post_deploy_checklist_0312b_qr_maps_rota.sh"
else
  echo "DRY_OK (sem --exec). Para loja: --exec + frase + senha."
fi
