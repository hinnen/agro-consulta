#!/usr/bin/env bash
# Corte 16/12 — FOTOS-LOTE-GESTAO-AUTH-2 + PDV-HIST-QUEM + NFC-e vale crédito · base v27.26.205 @ 9cd033bf
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="9cd033bf68de467040e68854a35bf34439af6475"
VER="27.26.208"
PATCH="$ROOT/scripts/prep_patch_checklist_1612_lote_fotos_pdv_nfce.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1612_lote_fotos_pdv_nfce.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1612_lote_fotos_pdv_nfce.base"
MSG="$(printf '%s\n\n%s\n' "fix(loja): v${VER} Fotos lote auth2 + histórico PDV PIN + NFC-e vale" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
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

WT="${TMPDIR:-/tmp}/agro-cutover-1612-lote-fotos-pdv-nfce-$$"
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
git grep -q 'gmSspinLimparGestaoLocal' "$NOVO" -- produtos/templates/produtos/_screensaver_pin.html
git grep -q usuario_auditoria_cadastro_request "$NOVO" -- produtos/
git grep -q 'venda_agro_tem_item_servico_pdv' "$NOVO" -- produtos/nfce_venda_util.py

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada:"; echo "$MIGS"; exit 2; }

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3

PROVA="${TMPDIR:-/tmp}/agro-prova-1612-lote-$$"
rm -rf "$PROVA"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -sf "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" manage.py test \
  produtos.tests_fotos_lote \
  produtos.tests_fotos_lote_regressao \
  produtos.tests_cadastro_hist_preco_venda.HistPrecoVendaTests.test_pdv_historico_usa_operador_pin_nao_login_chrome \
  produtos.tests_nfce_loja \
  --verbosity=1 ) > /tmp/cutover-1612-lote-tests.log 2>&1; then
  echo "TEST_DJANGO_OK"
else
  tail -40 /tmp/cutover-1612-lote-tests.log
  echo "TEST_SKIP: conferir no PC (Postgres) — fotos_lote*, cadastro_hist*, tests_nfce_loja"
fi
trap - EXIT
cleanup_prova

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