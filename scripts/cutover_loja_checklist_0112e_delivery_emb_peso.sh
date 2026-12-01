#!/usr/bin/env bash
# Corte 01/12e — Delivery: Outros tamanhos usam peso do cadastro (não «1 kg» velho).
# Em cima da loja v27.26.126 @ c5939617. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase/senha: push do commit pronto.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="c5939617"
VER="27.26.127"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0112e_delivery_emb_peso.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0112e_delivery_emb_peso.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0112e_delivery_emb_peso.base"
PREP_TAG="prep-0112e-delivery-emb-peso-v2726127"
WT="${TMPDIR:-/tmp}/agro-cutover-0112e-delivery-emb-peso-$$"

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
  printf '%s' "$VER" > "$WT/VERSION"
  grep -q "inferir_peso_texto_vinculo" "$WT/produtos/catalogo_delivery_util.py"
  grep -q "peCad || peDel" "$WT/produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
  git -C "$WT" add -A
  git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
    commit -m "prep(loja): v${VER} Delivery peso tamanhos do cadastro"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  trap - EXIT
  cleanup
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION")" == "$VER" ]]
git grep -q "inferir_peso_texto_vinculo" "$NOVO" -- produtos/catalogo_delivery_util.py
git grep -q "peCad || peDel" "$NOVO" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase+senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
else
  echo "DRY_OK (sem --exec). Para loja: --exec + frase + senha."
fi
