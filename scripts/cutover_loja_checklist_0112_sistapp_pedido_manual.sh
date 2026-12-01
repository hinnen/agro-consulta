#!/usr/bin/env bash
# Corte 01/12 — SistApp: botão Pedido (busca + carrinho + Zap).
# Em cima da loja v27.26.119 @ 4fc4e8c6. Não é merge do teste.
# Sem --exec só confere o patch. Não envia.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4fc4e8c6"
VER="27.26.120"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0112_sistapp_pedido_manual.patch"
WT="${TMPDIR:-/tmp}/agro-cutover-0112-pedido-$$"
git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch ausente"; exit 2; }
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
echo "OK: corte v$VER em cima de ${PROD:0:8}"
echo "Entra: botao Pedido no SistApp; busca+carrinho+Zap; 1 produto por linha."
echo "Tabela nova: nao."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Ctrl+F5 no SistApp. Pedido → buscar → carrinho → Zap."
[[ "${1:-}" != "--exec" ]] && exit 0
FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }
NOVO="$(git -C "$WT" rev-parse HEAD)"
git push origin "$NOVO:producao"
echo "PUSH OK v$VER"
echo "REVERT: git push origin ${PROD}:producao"
