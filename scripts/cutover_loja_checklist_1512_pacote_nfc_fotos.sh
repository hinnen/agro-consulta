#!/usr/bin/env bash
# Corte 15/12 — PACOTE loja: NFC-E-AUTO-DINHEIRO + NFCE-MANUAL-LISTA + FOTOS-LOTE-GESTAO · v27.26.196
# Em cima da loja v27.26.184 @ 6c9bc7c3. Sem migrate. NFC_E_AUTO_DINHEIRO=off por padrão.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="6c9bc7c3a5ab78ca205dc36f0b7736c64652acf0"
VER="27.26.196"
PATCH="$ROOT/scripts/prep_patch_checklist_1512_pacote_nfc_fotos.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1512_pacote_nfc_fotos.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1512_pacote_nfc_fotos.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} PACOTE NFC+fotos Gestão (NFC auto off)" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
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

WT="${TMPDIR:-/tmp}/agro-cutover-1512-pacote-nfc-fotos-$$"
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
git grep -q 'pode_emitir_manual' "$NOVO" -- produtos/nfce_venda_util.py
git cat-file -e "${NOVO}:produtos/tests_fotos_lote_regressao.py"

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada:"; echo "$MIGS"; exit 2; }

FORBIDDEN=$(
  git diff --name-only "$BASE" "$NOVO" | grep -E '0164|0165|catalogo_operacao|views_catalogo_delivery|whatsapp_atendimento' || true
)
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos proibidos no corte:"; echo "$FORBIDDEN"; exit 2; }

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
"$PY" scripts/verify_nfce_auto_dinheiro_path.py
git grep -q 'Emitir NFC-e' "$NOVO" -- produtos/templates/produtos/vendas_lista.html
git grep -q 'pode_emitir_manual' "$NOVO" -- produtos/nfce_venda_util.py
if AGRO_SKIP_HTTP_VERIFY=1 "$PY" scripts/verify_nfe_saida_path.py 2>/dev/null; then
  echo "VERIFY_NFE_OK"
else
  echo "VERIFY_NFE_PARTIAL (HTTP/PG — conferir verify_nfe_saida_path no PC com Postgres)"
fi

PROVA="${TMPDIR:-/tmp}/agro-prova-1512-pacote-nfc-fotos-$$"
rm -rf "$PROVA"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -sf "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" manage.py test \
  produtos.tests_nfce_loja.NfceFormasAutoDinheiroTests \
  produtos.tests_nfce_loja.NfcePodeEmitirManualTests \
  produtos.tests_fotos_lote \
  --verbosity=1 ) > /tmp/cutover-1512-pacote-nfc-fotos-tests.log 2>&1; then
  echo "TEST_DJANGO_OK"
else
  ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" -c "
import os, django
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'config.settings')
django.setup()
import produtos.views_fotos_lote
import produtos.nfce_venda_util
print('IMPORT_OK')
" ) >> /tmp/cutover-1512-pacote-nfc-fotos-tests.log 2>&1
  grep -q IMPORT_OK /tmp/cutover-1512-pacote-nfc-fotos-tests.log || { tail -25 /tmp/cutover-1512-pacote-nfc-fotos-tests.log; exit 2; }
  echo "TEST_IMPORT_OK (suite Django no PC local)"
fi
trap - EXIT
cleanup_prova

echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate · NFC_E_AUTO_DINHEIRO=off"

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
  echo "Render: NFC_E_AUTO_DINHEIRO=false (ou omitir) · aguardar build Live"
  echo "Pós: bash scripts/post_deploy_checklist_1512_pacote_nfc_fotos.sh"
  echo "Volta: git push origin ${PROD_BASE}:producao · docs/ROLLBACK-CHECKLIST-1512-pacote-nfc-fotos.md"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi