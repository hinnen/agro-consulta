#!/usr/bin/env bash
# Cutover Zap PC2 — PR #510 badge Esperando + som + Loja
# ff-only em whatsapp · sem migrate · sem Render/producao
# Uso:
#   ./scripts/cutover_zap_pc2_espera_badge_bip.sh           # só confere
#   ./scripts/cutover_zap_pc2_espera_badge_bip.sh --exec    # precisa frase+senha
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

PREP_REF="${PREP_REF:-HEAD}"
BASE_REF="origin/whatsapp"
ROLLBACK_TAG="rollback/pre-zap-espera-badge-bip-v272686"
SENHA_OK="99738595"
VER_ESPERADA="27.26.86"

git fetch origin whatsapp 2>/dev/null || true

BASE="$(git rev-parse --short "$BASE_REF")"
PREP="$(git rev-parse --short "$PREP_REF")"
VER="$(git show "$PREP_REF:VERSION" 2>/dev/null | tr -d '[:space:]' || echo ?)"
echo "whatsapp=$BASE PREP=$PREP VERSION=$VER"

git merge-base --is-ancestor "$BASE_REF" "$PREP_REF" || {
  echo "FAIL: tip não é ff-only sobre origin/whatsapp"
  exit 2
}
[[ "$VER" == "$VER_ESPERADA" ]] || {
  echo "FAIL: VERSION=$VER (esperado $VER_ESPERADA)"
  exit 2
}

# 15 s só atrás de zap_ensaio_pc
TMP_CHK="$(mktemp)"
trap 'rm -f "$TMP_CHK"' EXIT
git show "$PREP_REF:produtos/templates/produtos/atendimento_whatsapp.html" >"$TMP_CHK"
grep -F -q 'zap_ensaio_pc' "$TMP_CHK" || {
  echo "FAIL: flag ensaio ausente no template"
  exit 2
}
git show "$PREP_REF:produtos/static/produtos/js/atendimento_whatsapp.js" >"$TMP_CHK"
grep -F -q '5 * 60 * 1000' "$TMP_CHK" || {
  echo "FAIL: intervalo loja 5 min ausente no JS"
  exit 2
}

DELTA="$(git diff --name-only "$BASE_REF...$PREP_REF" | sort)"
echo "== delta files =="
echo "$DELTA"
MIG="$(echo "$DELTA" | grep -E '/migrations/[0-9]+_' || true)"
[[ -z "$MIG" ]] || {
  echo "FAIL: migrate $MIG"
  exit 2
}

echo "OK: PREP v$VER_ESPERADA · ff-only sobre whatsapp · sem migrate"
echo "Rollback tag planejada: $ROLLBACK_TAG (apontar p/ $BASE antes do merge)"
echo
echo "Cutover PC2 (manual após merge):"
echo "  1) git push origin $PREP:whatsapp   # só com senha+frase"
echo "  2) PC2: git fetch && git checkout whatsapp && git pull --ff-only"
echo "  3) reiniciar Django Zap se necessário"
echo "  4) Ctrl+F5 no Zap PC (e celular se aberto)"
echo "  5) Conferir: Loja=Centro padrão; som a cada 5 min; Sem Liberar stale"

[[ "${1:-}" != "--exec" ]] && exit 0

FRASE="${AGRO_PIN_FRASE:-${AGRO_LOJA_FRASE:-}}"
SENHA="${AGRO_LOJA_SENHA:-}"
[[ "$SENHA" == "$SENHA_OK" ]] || {
  echo "FAIL: senha"
  exit 3
}
echo "$FRASE" | grep -Eiq 'pode.*(zap|whatsapp|loja)|sobe.*(zap|whatsapp)|subir.*(zap|whatsapp)|mudar o zap|enviar.*(zap|whatsapp)' \
  || {
  echo "FAIL: autorização (frase Zap/loja)"
  exit 3
}

git push origin "$BASE_REF:refs/tags/$ROLLBACK_TAG" || true
git push origin "$PREP_REF:whatsapp"
echo "PUSH OK whatsapp ← $PREP (v$VER_ESPERADA). PC2: pull --ff-only + Ctrl+F5."
