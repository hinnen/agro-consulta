#!/usr/bin/env bash
# Corte 01/12 — SistApp: botão Pedido (busca + carrinho + Zap).
# Em cima da loja v27.26.119 @ 4fc4e8c6. Não é merge do teste.
# Sem --exec só confere o patch / commit pronto. Não envia.
# Com --exec + frase/senha: push rápido do commit já montado (tag prep), se a base não mudou.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4fc4e8c6"
VER="27.26.120"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0112_sistapp_pedido_manual.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0112_sistapp_pedido.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0112_sistapp_pedido.base"
PREP_TAG="prep-0112-sistapp-pedido-v2726120"
WT="${TMPDIR:-/tmp}/agro-cutover-0112-pedido-$$"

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
  grep -q "vl-hub-pedido" "$WT/produtos/templates/produtos/vendas_lojas_hub.html"
  grep -q "def vendas_lojas_pedido" "$WT/produtos/views.py"
  grep -q "vendas/lojas/pedido/" "$WT/produtos/urls.py"
  grep -q "codigo_fornecedor_auto" "$WT/produtos/views.py"
  test -f "$WT/produtos/templates/produtos/vendas_lojas_pedido.html"
  python3 - <<'PY' "$WT/produtos/templates/produtos/vendas_lojas_hub.html"
import sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(encoding="utf-8")
i_cat = t.find('class="vl-hub-catalogo"')
i_ped = t.find('class="vl-hub-pedido"')
i_fotos = t.find('class="vl-hub-fotos"')
assert 0 <= i_cat < i_ped < i_fotos, (i_cat, i_ped, i_fotos)
print("ordem hub OK")
PY
  git -C "$WT" add -A
  EMAIL="$(git -C "$ROOT" config user.email || true)"
  NAME="$(git -C "$ROOT" config user.name || true)"
  EMAIL="${EMAIL:-cursoragent@cursor.com}"
  NAME="${NAME:-Cursor Agent}"
  git -C "$WT" -c user.email="$EMAIL" -c user.name="$NAME" commit -m "prep(loja): v27.26.120 SistApp Pedido manual"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  printf '%s\n' "$NOVO" > "$READY_SHA_FILE"
  printf '%s\n' "$PROD" > "$READY_BASE_FILE"
  echo "OK: corte v$VER montado em cima de ${PROD:0:8} → ${NOVO:0:8}"
fi

echo "Entra: botao Pedido no SistApp; busca+carrinho+Zap; 1 produto por linha."
echo "Tabela nova: nao."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Ctrl+F5 no SistApp. Pedido → buscar → carrinho → Zap."
[[ "${1:-}" != "--exec" ]] && exit 0

FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }

# Reconfirma base no último segundo (loja aberta — se alguém subiu outra coisa, aborta).
git fetch origin producao
PROD_NOW="$(git rev-parse origin/producao)"
[[ "$PROD_NOW" == "$PROD" ]] || { echo "FAIL: producao mudou no meio ($PROD_NOW)"; exit 2; }

git push origin "$NOVO:producao"
echo "PUSH OK v$VER @ ${NOVO:0:8}"
echo "REVERT: git push origin ${PROD}:producao"
echo "POS: Ctrl+F5 SistApp · badge v$VER · Pedido → buscar → carrinho → Zap"
