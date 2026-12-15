#!/usr/bin/env bash
# Corte NFC-E-AUTO-DINHEIRO · v27.26.191 em cima da loja v27.26.184 @ 6c9bc7c3
# Sem --exec: só confere. Com --exec + frase + senha: push producao.
# Render: não definir NFC_E_AUTO_DINHEIRO ou =false (padrão do código).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="6c9bc7c3a5ab78ca205dc36f0b7736c64652acf0"
VER="27.26.191"
PATCH="$ROOT/scripts/prep_patch_nfce_auto_dinheiro.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_nfce_auto_dinheiro.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_nfce_auto_dinheiro.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} NFC-E-AUTO-DINHEIRO (flag desligada por padrão)" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
[[ "$BASE" == "$PROD_BASE" ]] || { echo "FAIL: base do kit inesperada ($BASE)"; exit 2; }
[[ "$PROD" == "$PROD_BASE" ]] || { echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça PREP se a loja mudou"; exit 2; }
[[ -f "$PATCH" && -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: kit ausente"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-nfce-auto-din-$$"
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
[[ "$(git rev-parse "${NOVO}^{tree}")" == "$TREE" ]] || { echo "FAIL: árvore do corte"; exit 2; }
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$BASE" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q 'nfce_auto_dinheiro_habilitado' "$NOVO" -- produtos/nfce_config_util.py
MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada:"; echo "$MIGS"; exit 2; }

echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate · NFC_E_AUTO_DINHEIRO=off por padrão"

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
  echo "Render: NFC_E_AUTO_DINHEIRO=false · /api/nfce/status/ formas_auto sem Dinheiro"
  echo "Pós: scripts/post_deploy_checklist_nfce_auto_dinheiro.sh"
  echo "Volta: git push origin ${PROD_BASE}:producao · docs/ROLLBACK-NFCE-AUTO-DINHEIRO.md"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi