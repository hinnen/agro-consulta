#!/usr/bin/env bash
# Corte 01/12d — LOTE: Pedido UX+Bipar+Zap + Delivery busca Outros tamanhos.
# Um único push em cima da loja v27.26.120 @ 7f24d5b3. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase/senha: push do commit pronto.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="7f24d5b3"
VER="27.26.126"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0112d_lote_pedido_ux_delivery.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0112d_lote_pedido_ux_delivery.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0112d_lote_pedido_ux_delivery.base"
PREP_TAG="prep-0112d-lote-pedido-ux-delivery-v2726126"
DELIVERY_SHA="a3bcd8f288aeb009760e4cad20b32044f0fce00e"
PEDIDO_SHA="bc07410cabb4ee7db14a2bea28be5e987b627427"
WT="${TMPDIR:-/tmp}/agro-cutover-0112d-lote-$$"

git fetch origin producao
git fetch origin "refs/tags/${PREP_TAG}:refs/tags/${PREP_TAG}" 2>/dev/null || true
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }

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
  if [[ -f "$PATCH" ]]; then
    git -C "$WT" apply --binary "$PATCH"
  else
    git -C "$WT" checkout "$DELIVERY_SHA" -- \
      produtos/catalogo_delivery_util.py \
      produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html \
      produtos/tests_delivery_embalagens_busca.py
    git -C "$WT" checkout "$PEDIDO_SHA" -- \
      produtos/templates/produtos/vendas_lojas_pedido.html
  fi
  printf '%s' "$VER" > "$WT/VERSION"
  grep -Fq "buscar_produtos_motor_pdv" "$WT/produtos/catalogo_delivery_util.py"
  grep -Fq "Buscar pelo nome ou código GM" "$WT/produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
  grep -Fq "btn-bip" "$WT/produtos/templates/produtos/vendas_lojas_pedido.html"
  grep -Fq "fmtQtdZap" "$WT/produtos/templates/produtos/vendas_lojas_pedido.html"
  grep -Fq "overlays-content" "$WT/produtos/templates/produtos/vendas_lojas_pedido.html"
  test -f "$WT/produtos/tests_delivery_embalagens_busca.py"
  git -C "$WT" add -A
  EMAIL="$(git -C "$ROOT" config user.email || true)"
  NAME="$(git -C "$ROOT" config user.name || true)"
  EMAIL="${EMAIL:-cursoragent@cursor.com}"
  NAME="${NAME:-Cursor Agent}"
  git -C "$WT" -c user.email="$EMAIL" -c user.name="$NAME" commit -m "prep(loja): v27.26.126 lote Pedido UX + Delivery busca"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  printf '%s\n' "$NOVO" > "$READY_SHA_FILE"
  printf '%s\n' "$PROD" > "$READY_BASE_FILE"
  echo "OK: corte v$VER montado em cima de ${PROD:0:8} → ${NOVO:0:8}"
fi

echo "Entra: Pedido UX+Bipar+Zap · Delivery Outros tamanhos (motor PDV)."
echo "Tabela nova: nao."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Ctrl+F5 SistApp Pedido + cadastro Delivery."
[[ "${1:-}" != "--exec" ]] && exit 0

FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }

git fetch origin producao
PROD_NOW="$(git rev-parse origin/producao)"
[[ "$PROD_NOW" == "$PROD" ]] || { echo "FAIL: producao mudou no meio ($PROD_NOW)"; exit 2; }

git push origin "$NOVO:producao"
echo "PUSH OK v$VER @ ${NOVO:0:8}"
echo "REVERT: git push origin ${PROD}:producao"
echo "POS: Ctrl+F5 · badge v$VER · Pedido + Delivery Outros tamanhos"
