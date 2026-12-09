#!/usr/bin/env bash
# Monta commit empilhado: planograma (0163) + QR aniv em cima da loja atual.
# HTML do kit vem com checkout do commit QR (evita CRLF no apply). Não mexe em producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4c081ae5"
VER="27.26.162"
SHA_KIT="61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"
WT="${TMPDIR:-/tmp}/agro-build-lote-0912-planograma-qr-$$"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }

PLANO_READY=""
if [[ -f scripts/prep_ready_0712c_planograma_expositor.sha ]]; then
  CAND="$(tr -d '[:space:]' < scripts/prep_ready_0712c_planograma_expositor.sha)"
  if git cat-file -e "${CAND}^{commit}" 2>/dev/null && [[ "$(git rev-parse "${CAND}^")" == "$PROD" ]]; then
    PLANO_READY="$CAND"
  fi
fi
for CAND in 536393b3 323325f818611e30c580818b6adf4a69b7272942 0e0cfa78; do
  if [[ -z "$PLANO_READY" ]] && git cat-file -e "${CAND}^{commit}" 2>/dev/null; then
    if [[ "$(git rev-parse "${CAND}^")" == "$PROD" ]]; then
      PLANO_READY="$(git rev-parse "$CAND")"
    fi
  fi
done
[[ -n "$PLANO_READY" ]] || { echo "FAIL: sem commit pronto planograma"; exit 2; }

QR_READY=29d7acb5658d4fb96d0a0bbc51ebdf4a44446946
git cat-file -e "${QR_READY}^{commit}"
[[ "$(git rev-parse "${QR_READY}^")" == "$PROD" ]]

# Patches UTF-8 (QR sem VERSION; HTML marcado -text no .gitattributes do patch)
git diff --binary "$PROD" "$PLANO_READY" > scripts/prep_patch_checklist_0712c_planograma_expositor.patch
git diff --binary "$PROD" "$QR_READY" -- . ':(exclude)VERSION' > scripts/prep_patch_checklist_0912_qr_aniv_html.patch

rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT

git -C "$WT" cherry-pick --no-commit "$PLANO_READY"
printf '%s' "27.26.161" > "$WT/VERSION"
git -C "$WT" add -A
git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
  commit -m "prep(loja): v27.26.161 PLANOGRAMA-EXPOSITOR save por expositor"
PLANO_SHA="$(git -C "$WT" rev-parse HEAD)"

# QR: checkout paths do commit pronto (HTML binary intacto) + VERSION do lote
git -C "$WT" checkout "$QR_READY" -- \
  .gitattributes \
  produtos/qr_publico_util.py \
  produtos/views_qr_publico.py \
  produtos/tests_qr_publico.py \
  produtos/static/produtos/qr/aniversario-agro-mais.html \
  scripts/smoke_qr_publico.py \
  scripts/verify_qr_publico_path.py
printf '%s' "$VER" > "$WT/VERSION"
test -f "$WT/produtos/static/produtos/qr/aniversario-agro-mais.html"
test -f "$WT/produtos/migrations/0163_planograma_expositor.py"
grep -q "ler_html_aniversario" "$WT/produtos/views_qr_publico.py"
grep -q "class PlanogramaExpositor" "$WT/produtos/models.py"
git -C "$WT" add -A
git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
  commit -m "prep(loja): v${VER} lote planograma expositor + QR aniv HTML"
LOTE_SHA="$(git -C "$WT" rev-parse HEAD)"

git diff --binary "$PROD" "$LOTE_SHA" > scripts/prep_patch_checklist_0912_lote_planograma_qr.patch
printf '%s' "$LOTE_SHA" > scripts/prep_ready_0912_lote_planograma_qr.sha
printf '%s' "$PROD" > scripts/prep_ready_0912_lote_planograma_qr.base
printf '%s' "$LOTE_SHA" > scripts/prep_ready_0912_qr_aniv_html_after_planograma.sha
printf '%s' "$PLANO_SHA" > scripts/prep_ready_0912_qr_aniv_html_after_planograma.base
printf '%s' "$PLANO_SHA" > scripts/prep_ready_0712c_planograma_expositor.sha
printf '%s' "$PROD" > scripts/prep_ready_0712c_planograma_expositor.base

trap - EXIT
cleanup

[[ "$(git rev-parse "${PLANO_SHA}^")" == "$PROD" ]]
[[ "$(git rev-parse "${LOTE_SHA}^")" == "$PLANO_SHA" ]]
[[ "$(git show "${LOTE_SHA}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
python scripts/_sha_html_check.py "$LOTE_SHA" | head -1 | grep -qx "$SHA_KIT"
git cat-file -e "${LOTE_SHA}:produtos/migrations/0163_planograma_expositor.py"
echo "PLANO_SHA=${PLANO_SHA}"
echo "LOTE_SHA=${LOTE_SHA}"
echo "BUILD_OK lote v${VER} em cima de ${PROD:0:8}"
