#!/usr/bin/env bash
# Hotfix 16/12 — FOTOS-LOTE-GESTAO-AUTH-2 (sessionStorage vs Django) · base v27.26.205 @ 9cd033bf
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="9cd033bf68de467040e68854a35bf34439af6475"
VER="27.26.206"
PATCH="$ROOT/scripts/prep_patch_checklist_1612_fotos_lote_gestao_auth2.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1612_fotos_lote_gestao_auth2.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1612_fotos_lote_gestao_auth2.base"
MSG="$(printf '%s\n\n%s\n' "fix(loja): v${VER} Fotos lote — sync gestao_pin no servidor (JS v9)" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
[[ "$BASE" == "$PROD_BASE" ]] || { echo "FAIL: base do kit inesperada ($BASE)"; exit 2; }
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça PREP se a loja mudou"
  exit 2
}
[[ -f "$PATCH" && -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: kit ausente"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-1612-fotos-lote-auth2-$$"
rm -rf "$WT"
git worktree add --detach "$WT" "$BASE"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
echo "$VER" > "$WT/VERSION"
git -C "$WT" add -A
TREE="$(git -C "$WT" write-tree)"
ESPERADO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
if git cat-file -e "${ESPERADO}^{commit}" 2>/dev/null \
  && [[ "$(git rev-parse "${ESPERADO}^{tree}")" == "$TREE" ]] \
  && [[ "$(git rev-parse "${ESPERADO}^")" == "$BASE" ]]; then
  NOVO="$ESPERADO"
else
  NOVO="$(git commit-tree "$TREE" -p "$BASE" -m "$MSG")"
fi
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$BASE" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q 'fotos_lote.js?v=9' "$NOVO" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q 'gmSspinLimparGestaoLocal' "$NOVO" -- produtos/templates/produtos/_screensaver_pin.html

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada:"; echo "$MIGS"; exit 2; }

echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  SENHA_OK="99738595"
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Volta: git push origin ${PROD_BASE}:producao (senha)"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi