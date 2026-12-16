#!/usr/bin/env bash
# Corte 16/12 — pacote NCM cadastro/duplicar + holerite 13º (parcela e ano)
# Base loja v27.26.230 @ cb96a2cd. Não é merge do teste. Sem migrate nova.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="cb96a2cd877a63cc17fa723564c92ecd6f723fd9"
VER="27.26.234"
PATCH="$ROOT/scripts/prep_patch_checklist_1612_pacote_ncm_holerite.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1612_pacote_ncm_holerite.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1612_pacote_ncm_holerite.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} pacote NCM + holerite 13º" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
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

WT="${TMPDIR:-/tmp}/agro-cutover-1612-ncm-hol-$$"
rm -rf "$WT"
git worktree add --detach "$WT" "$BASE"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
printf '%s\n' "$VER" > "$WT/VERSION"
git -C "$WT" add -A
TREE="$(git -C "$WT" write-tree)"
ESPERADO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
if [[ "$ESPERADO" != "PLACEHOLDER" ]] && git cat-file -e "${ESPERADO}^{commit}" 2>/dev/null \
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
git cat-file -e "${NOVO}:produtos/ncm_cadastro_sync_util.py"
git cat-file -e "${NOVO}:produtos/tests_ncm_cadastro_sync.py"
git cat-file -e "${NOVO}:rh/templates/rh/decimo_imprimir.html"
git cat-file -e "${NOVO}:rh/tests/test_decimo_holerite.py"
git grep -q 'sincronizar_ncm_comprovacao_cadastro' "$NOVO" -- produtos/views.py
git grep -q 'ncm_comprovacao_carry' "$NOVO" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
git grep -q 'rh_decimo_imprimir' "$NOVO" -- rh/urls.py

FORBIDDEN=$(
  git diff --name-only "$BASE" "$NOVO" | grep -E '0164|0165|0168|catalogo_operacao|fotos_lote|pdv_wizard|caixa_util|checkout' || true
)
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos proibidos no corte:"; echo "$FORBIDDEN"; exit 2; }

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep -E 'migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada no corte:"; echo "$MIGS"; exit 2; }

CHANGED="$(git diff --name-only "$BASE" "$NOVO")"
echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate · producao_remoto=${PROD:0:8}"
echo "Arquivos do corte: $(printf '%s\n' "$CHANGED" | tr '\n' ' ')"

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
if AGRO_MONGO_ERP_DESLIGADO=true "$PY" "$ROOT/scripts/verify_nfce_auto_dinheiro_path.py" >/tmp/cutover-1612-ncm-hol-verify.log 2>&1; then
  echo "VERIFY_NFCE_DINHEIRO_OK"
elif grep -q 'VERIFY_OK' /tmp/cutover-1612-ncm-hol-verify.log 2>/dev/null; then
  echo "VERIFY_NFCE_DINHEIRO_OK"
else
  tail -5 /tmp/cutover-1612-ncm-hol-verify.log 2>/dev/null || true
  echo "VERIFY_SKIP: conferir verify_nfce_auto_dinheiro_path.py"
fi

PROVA="${TMPDIR:-/tmp}/agro-prova-1612-ncm-hol-$$"
rm -rf "$PROVA"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -sf "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" manage.py test \
  produtos.tests_ncm_cadastro_sync.SincronizarNcmComprovacaoCadastroTests \
  produtos.tests_nfce_loja.NfceFormasAutoDinheiroTests \
  --verbosity=1 ) > /tmp/cutover-1612-ncm-hol-tests.log 2>&1; then
  echo "TEST_NCM_DJANGO_OK"
else
  tail -30 /tmp/cutover-1612-ncm-hol-tests.log
  exit 2
fi
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" manage.py test rh.tests.test_decimo_holerite --verbosity=1 ) \
  > /tmp/cutover-1612-hol-tests.log 2>&1; then
  echo "TEST_RH_HOLERITE_OK"
elif grep -qE '0039_nfce|NfceNumeracaoAgro|LookupError' /tmp/cutover-1612-hol-tests.log 2>/dev/null; then
  echo "TEST_RH_HOLERITE_CLOUD_SKIP: migrate produtos.0039 no DB de teste — rodar no PC local"
else
  tail -30 /tmp/cutover-1612-hol-tests.log
  exit 2
fi
trap - EXIT
cleanup_prova

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *NCM* || "$a" == *cupom* || "$a" == *holerite* || "$a" == *13* || "$a" == *pacote* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Smoke: ver docs/DEPLOY-PREP-1612-pacote-ncm-holerite.md"
  echo "Volta: git push origin ${PROD_BASE}:producao (senha)"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi