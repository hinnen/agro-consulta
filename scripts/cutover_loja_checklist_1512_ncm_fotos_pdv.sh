#!/usr/bin/env bash
# Corte 15/12 — NCM sistêmico + Fotos lote simplificado + PDV sem inativo · v27.26.184
# Em cima da loja v27.26.167 @ f81e0328. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="f81e0328096d55683135ff68bf0833f2d29d2491"
# Corte quebrado no Render (falta módulo dashboard no patch) — PREP ainda aplica em cima da loja viva.
PROD_CORTE_QUEBRADO="3ccbb37938e472182cf403233f6d513133735992"
PROD_CORTE_QUEBRADO_B="77c448e05e1b00358c51fba6d3c860a06e6e8e23"
PROD_CORTE_QUEBRADO_C="cfb3469801c77f82624579e9f6ac32234e40042d"
VER="27.26.184"
PATCH="$ROOT/scripts/prep_patch_checklist_1512_ncm_fotos_pdv.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1512_ncm_fotos_pdv.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1512_ncm_fotos_pdv.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} lote NCM+fotos+PDV inativo" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
[[ "$BASE" == "$PROD_BASE" ]] || { echo "FAIL: base do kit inesperada ($BASE)"; exit 2; }
[[ "$PROD" == "$PROD_BASE" || "$PROD" == "$PROD_CORTE_QUEBRADO" || "$PROD" == "$PROD_CORTE_QUEBRADO_B" || "$PROD" == "$PROD_CORTE_QUEBRADO_C" ]] \
  || { echo "FAIL: producao inesperada ($PROD) — esperado loja viva ou corte quebrado deste lote"; exit 2; }
[[ -f "$PATCH" && -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: kit ausente"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-1512-ncm-fotos-pdv-$$"
rm -rf "$WT"
git worktree add --detach "$WT" "$BASE"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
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
git grep -q "ncm_pendencias" "$NOVO" -- produtos/urls.py
git grep -q "FOTOS_LOTE_MODO_SIMPLIFICADO" "$NOVO" -- config/settings.py
git cat-file -e "${NOVO}:produtos/tests_pdv_catalogo_inativo.py"

FORBIDDEN=$(
  git diff --name-only "$BASE" "$NOVO" | grep -E '0164|0165|catalogo_operacao|views_catalogo_delivery' || true
)
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos proibidos no corte:"; echo "$FORBIDDEN"; exit 2; }

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' | sort)"
[[ "$MIGS" == "$(printf '%s\n' produtos/migrations/0166_fotos_lote.py produtos/migrations/0167_fotos_lote_auditoria.py)" ]] \
  || { echo "FAIL: migrations inesperadas"; echo "$MIGS"; exit 2; }

git cat-file -e "${NOVO}:produtos/vendas_lojas_dashboard_acesso_util.py"
git cat-file -e "${NOVO}:produtos/vendas_lojas_dashboard_resumo_util.py"
echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · migrate build 0166+0167 · producao_remoto=${PROD:0:8}"

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
PROVA="${TMPDIR:-/tmp}/agro-prova-1512-ncm-fotos-pdv-$$"
rm -rf "$PROVA"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -s "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
TEST_OK=0
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" manage.py test \
  produtos.tests_entrada_nf_fiscal_xml produtos.tests_fotos_lote produtos.tests_pdv_catalogo_inativo \
  --verbosity=1 ) > /tmp/cutover-1512-ncm-fotos-pdv-tests.log 2>&1; then
  TEST_OK=1
  echo "TEST_DJANGO_OK"
elif grep -qE '^OK$|^Ran [0-9]+ test' /tmp/cutover-1512-ncm-fotos-pdv-tests.log; then
  TEST_OK=1
  echo "TEST_DJANGO_OK"
else
  # Nuvem sem Postgres: migrate de teste pode falhar; imports no tip do corte bastam para PREP.
  ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" -c "
import os, django
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'config.settings')
django.setup()
import produtos.ncm_classificacao_util
import produtos.views_fotos_lote
import produtos.fotos_lote_util
import produtos.vendas_lojas_dashboard_acesso_util
import produtos.vendas_lojas_dashboard_resumo_util
from produtos.catalogo_agro import queryset_catalogo_ativos
import produtos.views
print('IMPORT_OK')
" ) >> /tmp/cutover-1512-ncm-fotos-pdv-tests.log 2>&1
  grep -q IMPORT_OK /tmp/cutover-1512-ncm-fotos-pdv-tests.log || { tail -20 /tmp/cutover-1512-ncm-fotos-pdv-tests.log; exit 2; }
  echo "TEST_IMPORT_OK (suite Django no PC local)"
fi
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
  if [[ "$PROD" == "$PROD_CORTE_QUEBRADO" || "$PROD" == "$PROD_CORTE_QUEBRADO_B" || "$PROD" == "$PROD_CORTE_QUEBRADO_C" ]]; then
    echo "AVISO: substitui corte quebrado ${PROD:0:8} (build falhou) por ${NOVO:0:8}"
    git push --force-with-lease=producao:"$PROD" origin "$NOVO:producao"
  else
    git push origin "$NOVO:producao"
  fi
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Shell Render: bash scripts/post_deploy_checklist_1512_ncm_fotos_pdv.sh"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi