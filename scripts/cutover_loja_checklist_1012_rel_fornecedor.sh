#!/usr/bin/env bash
# Corte 10/12 — relatórios por fornecedor · v27.26.167
# Em cima da loja v27.26.162 @ 27d31010. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="27d31010df7a1e0e41384c84c932c7b9afe24aee"
VER="27.26.167"
PATCH="$ROOT/scripts/prep_patch_checklist_1012_rel_fornecedor.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1012_rel_fornecedor.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1012_rel_fornecedor.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} relatórios por fornecedor" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"
export GIT_AUTHOR_DATE="2026-12-10 19:36:05 +0000"
export GIT_COMMITTER_DATE="2026-12-10 19:36:05 +0000"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO" ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
[[ -f "$PATCH" && -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: kit ausente"; exit 2; }
[[ "$(tr -d '[:space:]' < "$READY_BASE_FILE")" == "$PROD" ]] || { echo "FAIL: base do kit não é a loja"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-1012-rel-fornecedor-$$"
rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
git -C "$WT" add -A
TREE="$(git -C "$WT" write-tree)"
ESPERADO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
if git cat-file -e "${ESPERADO}^{commit}" 2>/dev/null \
  && [[ "$(git rev-parse "${ESPERADO}^{tree}")" == "$TREE" ]] \
  && [[ "$(git rev-parse "${ESPERADO}^")" == "$PROD" ]]; then
  NOVO="$ESPERADO"
else
  NOVO="$(git commit-tree "$TREE" -p "$PROD" -m "$MSG")"
fi
[[ "$(git rev-parse "${NOVO}^{tree}")" == "$TREE" ]] || { echo "FAIL: árvore do corte"; exit 2; }
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q "relatorios_vendas_fornecedor" "$NOVO" -- produtos/urls.py
git grep -q "filtros_fornecedor_request" "$NOVO" -- produtos/relatorios_vendas_util.py

ESPERADOS=$'VERSION\nprodutos/relatorios_central_views.py\nprodutos/relatorios_vendas_util.py\nprodutos/templates/produtos/includes/relatorios_help_agents.html\nprodutos/templates/produtos/relatorios_generico.html\nprodutos/templates/produtos/relatorios_hub.html\nprodutos/tests_rel_fornecedor_path.py\nprodutos/tests_relatorios_central_filtros.py\nprodutos/urls.py\nscripts/verify_rel_fornecedor_path.py'
GOT="$(git diff --name-only "$PROD" "$NOVO" | sort)"
[[ "$GOT" == "$(printf '%s\n' "$ESPERADOS" | sort)" ]] || { echo "FAIL: arquivos do corte"; echo "$GOT"; exit 2; }
echo "OK: corte ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · 10 arquivos · sem migrate"

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
PROVA="${TMPDIR:-/tmp}/agro-prova-1012-rel-fornecedor-$$"
rm -rf "$PROVA"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -s "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
"$PY" "$PROVA/scripts/verify_rel_fornecedor_path.py" > /tmp/cutover-1012-rel-fornecedor.log 2>&1
grep -q VERIFY_OK /tmp/cutover-1012-rel-fornecedor.log
( cd "$PROVA" && "$PY" manage.py test produtos.tests_relatorios_central_filtros --verbosity=1 ) > /tmp/cutover-1012-rel-fornecedor-tests.log 2>&1
grep -q "^OK$" /tmp/cutover-1012-rel-fornecedor-tests.log
trap - EXIT
cleanup_prova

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
  echo "Shell Render: bash scripts/post_deploy_checklist_1012_rel_fornecedor.sh"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
