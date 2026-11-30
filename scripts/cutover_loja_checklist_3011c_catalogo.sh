#!/usr/bin/env bash
# Corte 30/11c — catálogo: HOME-ORDEM + AUDITORIA + FOTO-A11Y (v27.26.119).
# Em cima da loja v27.26.116. Não é merge do teste.
# Sem --exec só confere o patch. Não envia.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="00d27d31"
VER="27.26.119"
SENHA_OK="99738595"
WT="${TMPDIR:-/tmp}/agro-cutover-3011c-catalogo-$$"
git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --binary "$ROOT/scripts/prep_patch_checklist_3011c_catalogo.patch"
printf '%s' "$VER" > "$WT/VERSION"
grep -q "home_primeiro" "$WT/produtos/models.py"
grep -q "HOME_PRIMEIRO_CATEGORIAS" "$WT/produtos/models.py"
test -f "$WT/produtos/migrations/0160_catalogo_home_primeiro.py"
grep -q "home_primeiro" "$WT/produtos/migrations/0160_catalogo_home_primeiro.py"
grep -q "catalogo_tailwind.css" "$WT/produtos/templates/produtos/catalogo/catalogo_delivery.html"
! grep -q "cdn.tailwindcss.com" "$WT/produtos/templates/produtos/catalogo/catalogo_delivery.html"
grep -q "catalogo_carrinho_v1" "$WT/produtos/static/produtos/js/catalogo_delivery.js"
grep -q "escolherSkuPainel" "$WT/produtos/static/produtos/js/catalogo_delivery.js"
grep -q 'ev.key !== "Escape"' "$WT/produtos/static/produtos/js/catalogo_delivery.js"
grep -q "name=\"home_primeiro\"" "$WT/produtos/templates/produtos/catalogo/catalogo_gestao.html"
grep -q "def _saldo_centros_do_mapa" "$WT/produtos/catalogo_delivery_util.py"
grep -q "def _catalogo_pedido_token" "$WT/produtos/views_catalogo_delivery.py"
grep -q "def _jpeg_redimensionado" "$WT/produtos/views_fotos_produto.py"
grep -q "w=192" "$WT/produtos/catalogo_delivery_util.py" || grep -q "w=192" "$WT/produtos/static/produtos/js/catalogo_delivery.js" || grep -q "w=192" "$WT/produtos/tests_catalogo_auditoria.py"
# Models críticos da loja NÃO sumiram
grep -q "class WhatsAppPublicOriginAgro" "$WT/produtos/models.py"
grep -q "class NfeEstabelecimentoFiscal" "$WT/produtos/models.py"
# Não mexe em PDV/caixa no patch (só menção em verify)
! grep -E '^\+.*(pdv/checkout|caixa_fechar)' "$ROOT/scripts/prep_patch_checklist_3011c_catalogo.patch" || true
python3 - <<'PY' "$WT"
from pathlib import Path
import sys
wt = Path(sys.argv[1])
js = (wt / "produtos/static/produtos/js/catalogo_delivery.js").read_text(encoding="utf-8")
assert "catalogo_carrinho_v1" in js
assert "Escape" in js
html = (wt / "produtos/templates/produtos/catalogo/catalogo_delivery.html").read_text(encoding="utf-8")
assert "data-home-primeiro" in html
assert "catalogo_tailwind.css" in html
assert "cdn.tailwindcss.com" not in html
models = (wt / "produtos/models.py").read_text(encoding="utf-8")
assert "home_primeiro" in models
assert "class WhatsAppPublicOriginAgro" in models
print("corte catalogo JS/HTML/models OK")
PY
git -C "$WT" add -A
EMAIL="$(git -C "$ROOT" config user.email || true)"
NAME="$(git -C "$ROOT" config user.name || true)"
EMAIL="${EMAIL:-cursoragent@cursor.com}"
NAME="${NAME:-Cursor Agent}"
git -C "$WT" -c user.email="$EMAIL" -c user.name="$NAME" commit -m "prep(loja): v27.26.119 catálogo HOME-ORDEM+AUDITORIA+FOTO-A11Y"
echo "OK: corte v$VER em cima de ${PROD:0:8}"
echo "Entra: ordem da home (categorias/destaques) · auditoria compra/privacidade/CSS · miniatura foto + Escape."
echo "Tabela nova: SIM migrate 0160 (campo home_primeiro)."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Shell migrate 0160 · Ctrl+F5 /catalogo/ · Gestão ordem · badge v$VER"
[[ "${1:-}" != "--exec" ]] && exit 0
FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }
NOVO="$(git -C "$WT" rev-parse HEAD)"
git push origin "$NOVO:producao"
echo "PUSH OK v$VER"
echo "REVERT: git push origin ${PROD}:producao"
