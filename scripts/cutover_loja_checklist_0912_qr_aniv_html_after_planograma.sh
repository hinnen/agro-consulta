#!/usr/bin/env bash
# Corte QR-ANIV-HTML recalculado DEPOIS do planograma na loja.
# Base esperada = tip planograma (v27.26.161). Alvo v27.26.162.
# Preferir o lote único (cutover_loja_checklist_0912_lote_planograma_qr.sh) se os dois sobem juntos.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
VER="27.26.162"
SENHA_OK="99738595"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0912_qr_aniv_html_after_planograma.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0912_qr_aniv_html_after_planograma.base"
SHA_KIT="61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
BASE_ESPERADA="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
[[ "$PROD" == "$BASE_ESPERADA" ]] || {
  echo "FAIL: producao=$PROD base_pronta=$BASE_ESPERADA"
  echo "Se o planograma ainda não subiu, use o corte isolado QR ou o lote."
  echo "Se a loja mudou, rode scripts/_build_lote_0912_planograma_qr.sh de novo."
  exit 2
}
NOVO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
git cat-file -e "${NOVO}^{commit}"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
PY=python3
command -v python >/dev/null 2>&1 && PY=python
HTML_SHA="$("$PY" -c "import hashlib,subprocess; b=subprocess.check_output(['git','show','${NOVO}:produtos/static/produtos/qr/aniversario-agro-mais.html']); print(hashlib.sha256(b).hexdigest())")"
[[ "$HTML_SHA" == "$SHA_KIT" ]] || { echo "FAIL: SHA HTML=$HTML_SHA"; exit 2; }
echo "OK: QR after planograma ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · sem migrate nova"

"$PY" scripts/verify_qr_publico_path.py | tee /tmp/cutover-0912-qr-after-plan.log
grep -q VERIFY_OK /tmp/cutover-0912-qr-after-plan.log

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
