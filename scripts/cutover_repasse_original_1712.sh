#!/usr/bin/env bash
# Sem --exec: somente conferência. --exec só após frase + senha no chat.
set -euo pipefail
cd "$(dirname "$0")/.."
BASE=f676789a2559e7fa53e905eaa14426b8896cb242
PREP=origin/deploy/prep-repasse-original-1712
git fetch origin refs/heads/producao:refs/remotes/origin/producao refs/heads/deploy/prep-repasse-original-1712:refs/remotes/origin/deploy/prep-repasse-original-1712
[[ "$(git rev-parse origin/producao)" == "$BASE" ]] || { echo 'Produção mudou; refazer preparo'; exit 2; }
git merge-base --is-ancestor "$BASE" "$PREP"
git diff --exit-code "$BASE" "$PREP" -- produtos/templates/produtos/partials/pdv/repasse_vila_overlay.html
git diff --check "$BASE" "$PREP"
git diff --name-only "$BASE" "$PREP"
echo 'Conferência OK: produção não foi alterada.'
[[ "${1:-}" == '--exec' ]] || exit 0
[[ "${AGRO_LOJA_AUTORIZADA:-}" == 'frase_e_senha_conferidas_no_chat' ]] || { echo 'Falta autorização conferida no chat'; exit 3; }
git push origin "$BASE:refs/heads/rollback/pre-repasse-original-1712"
git push origin "$PREP:refs/heads/producao"
echo 'Push feito. Aguardar Render Live, confirmar migrate 0169 e healthz antes de liberar vendas.'
