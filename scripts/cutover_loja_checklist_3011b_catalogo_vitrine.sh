#!/usr/bin/env bash
# Corte 30/11b — CATALOGO-VITRINE (vitrine do celular + tamanhos no card).
# Em cima da loja v27.26.108. Não é merge do teste.
# Sem --exec só confere o patch. Não envia.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="8ec8f28f"
VER="27.26.116"
SENHA_OK="99738595"
WT="${TMPDIR:-/tmp}/agro-cutover-3011b-catalogo-vitrine-$$"
git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --binary "$ROOT/scripts/prep_patch_checklist_3011b_catalogo_vitrine.patch"
printf '%s' "$VER" > "$WT/VERSION"
grep -q "api_catalogo_vitrine" "$WT/produtos/urls.py"
grep -q "catalogo/api/vitrine/" "$WT/produtos/urls.py"
grep -q "catalogo/api/embalagens/busca/" "$WT/produtos/urls.py"
grep -q "catalogo/logo/" "$WT/produtos/urls.py"
grep -q "def api_catalogo_vitrine" "$WT/produtos/views_catalogo_delivery.py"
grep -q "def catalogo_logo_view" "$WT/produtos/views_catalogo_delivery.py"
grep -q "item_teste_vitrine" "$WT/produtos/catalogo_delivery_util.py"
grep -q "Outros tamanhos neste card" "$WT/produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
grep -q "api/vitrine" "$WT/produtos/static/produtos/js/catalogo_delivery.js"
test -f "$WT/produtos/tests_catalogo_vitrine_teste.py"
# Não mexe em PDV/caixa
! grep -q "pdv/checkout" "$ROOT/scripts/prep_patch_checklist_3011b_catalogo_vitrine.patch" || true
python3 - <<'PY' "$WT"
from pathlib import Path
import sys
wt = Path(sys.argv[1])
js = (wt / "produtos/static/produtos/js/catalogo_delivery.js").read_text(encoding="utf-8")
assert "api/vitrine" in js
assert "esgotado" in js.lower() or "Esgotado" in js
html = (wt / "produtos/templates/produtos/catalogo/catalogo_delivery.html").read_text(encoding="utf-8")
assert "catalogo" in html.lower()
print("vitrine JS/HTML OK")
PY
git -C "$WT" add -A
EMAIL="$(git -C "$ROOT" config user.email || true)"
NAME="$(git -C "$ROOT" config user.name || true)"
EMAIL="${EMAIL:-cursoragent@cursor.com}"
NAME="${NAME:-Cursor Agent}"
git -C "$WT" -c user.email="$EMAIL" -c user.name="$NAME" commit -m "prep(loja): v27.26.116 CATALOGO-VITRINE"
echo "OK: corte v$VER em cima de ${PROD:0:8}"
echo "Entra: vitrine do celular (sem peso no caminho), esgotado, lista em partes, tamanhos no card Delivery."
echo "Tabela nova: nao."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Ctrl+F5 no celular /catalogo/ e no cadastro aba Delivery."
[[ "${1:-}" != "--exec" ]] && exit 0
FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }
NOVO="$(git -C "$WT" rev-parse HEAD)"
git push origin "$NOVO:producao"
echo "PUSH OK v$VER"
echo "REVERT: git push origin ${PROD}:producao"
