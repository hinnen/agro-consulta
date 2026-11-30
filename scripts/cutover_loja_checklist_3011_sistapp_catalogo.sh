#!/usr/bin/env bash
# Corte 30/11 — SistApp: botão Catálogo (3ª) + Tarefas por último + aviso Continuar.
# Em cima da loja v27.26.107. Não é merge do teste.
# Sem --exec só confere o patch. Não envia.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="139d74b9"
VER="27.26.108"
SENHA_OK="99738595"
WT="${TMPDIR:-/tmp}/agro-cutover-3011-catalogo-$$"
git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --binary "$ROOT/scripts/prep_patch_checklist_3011_sistapp_catalogo.patch"
printf '%s' "$VER" > "$WT/VERSION"
grep -q "vl-hub-catalogo" "$WT/produtos/templates/produtos/vendas_lojas_hub.html"
grep -q "Aplicativo teste ainda" "$WT/produtos/templates/produtos/vendas_lojas_catalogo.html"
grep -q "def vendas_lojas_catalogo" "$WT/produtos/views.py"
grep -q "vendas/lojas/catalogo/" "$WT/produtos/urls.py"
# Tarefas depois de Catálogo no HTML
python3 - <<'PY' "$WT/produtos/templates/produtos/vendas_lojas_hub.html"
import sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(encoding="utf-8")
i_cat = t.find('class="vl-hub-catalogo"')
i_tar = t.rfind('class="vl-hub-tarefas"')
i_zap = t.find('class="vl-hub-whatsapp"')
assert 0 <= i_zap < i_cat < i_tar, (i_zap, i_cat, i_tar)
print("ordem hub OK")
PY
git -C "$WT" add -A
EMAIL="$(git -C "$ROOT" config user.email || true)"
NAME="$(git -C "$ROOT" config user.name || true)"
EMAIL="${EMAIL:-cursoragent@cursor.com}"
NAME="${NAME:-Cursor Agent}"
git -C "$WT" -c user.email="$EMAIL" -c user.name="$NAME" commit -m "prep(loja): v27.26.108 SistApp Catálogo no menu"
echo "OK: corte v$VER em cima de ${PROD:0:8}"
echo "Entra: Catálogo na 3a posição; Tarefas por último; aviso Continuar abre /catalogo/ no app."
echo "Tabela nova: nao."
echo "VOLTA: git push origin ${PROD}:producao"
echo "DEPOIS: Ctrl+F5 no SistApp. Catálogo → Continuar."
[[ "${1:-}" != "--exec" ]] && exit 0
FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || { echo "FAIL: senha"; exit 3; }
echo "$FRASE" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)|continuar.*(produ[cç][aã]o|producao)' || { echo "FAIL: autorizacao"; exit 3; }
NOVO="$(git -C "$WT" rev-parse HEAD)"
git push origin "$NOVO:producao"
echo "PUSH OK v$VER"
echo "REVERT: git push origin ${PROD}:producao"
