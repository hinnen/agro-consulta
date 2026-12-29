#!/usr/bin/env bash
# Corte 29/12: bcebf0a5 (loja, v27.26.339) + busca sem piscar no caixa e na Gestao (v27.26.340).
# So envia os SHAs conferidos. Sem modo, ou com Conferir, nada e enviado.
#   bash internal/corte-loja-2912-piscada/enviar.sh Conferir | Enviar | Voltar
# Enviar e Voltar exigem na mesma chamada: AGRO_CONFIRMA (ENVIAR-LOJA-2912P ou VOLTAR-LOJA-2912P),
# AGRO_LOJA_FRASE e AGRO_LOJA_SENHA.
set -euo pipefail

AQUI="$(cd "$(dirname "$0")" && pwd)"
cd "$AQUI/../.."
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="bcebf0a5838ff726bf7a3d0f641d8fe22bf0c6fc"
ARVORE_LOJA="3883a1d8986a0937c0723e9360638688f7cdcdae"
CORTE="af890c7f5a995aefabf32c71adffd0c44ad31eb7"
ARVORE_CORTE="5bfa7ab0e7df97ab4fed3b86a5e0f0e829a4cedb"
VOLTA="87097abaf8b942ca2b34729419721540714161a8"
SENHA_SHA256="524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
REF="refs/cortes/loja-2912-piscada"

falha() { echo "FALHOU: $*"; exit 2; }

autorizar() {
  [[ "${AGRO_CONFIRMA:-}" == "$1" ]] || falha "falta AGRO_CONFIRMA=$1"
  [[ "$(printf %s "${AGRO_LOJA_SENHA:-}" | sha256sum | cut -d' ' -f1)" == "$SENHA_SHA256" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq '(pode|sobe|subir|enviar|manda).*(produ|loja|enviar|subir)' || falha "falta a frase de autorizacao"
}

producao() { git fetch -q "$REMOTE" producao; git rev-parse FETCH_HEAD; }

pacote() {
  producao >/dev/null
  git fetch -q "$AQUI/corte-loja-2912-piscada.bundle" "+$REF-corte:$REF-corte" "+$REF-volta:$REF-volta" || falha "bundle nao importou"
  [[ "$(git rev-parse "$REF-corte")" == "$CORTE" && "$(git rev-parse "$REF-volta")" == "$VOLTA" ]] || falha "SHA do bundle"
  [[ "$(git rev-parse "$CORTE^{tree}")" == "$ARVORE_CORTE" && "$(git rev-parse "$CORTE^")" == "$LOJA" ]] || falha "arvore ou pai do corte"
  [[ "$(git rev-parse "$VOLTA^{tree}")" == "$ARVORE_LOJA" && "$(git rev-parse "$VOLTA^")" == "$CORTE" ]] || falha "arvore ou pai da volta"
  if git diff --name-only "$LOJA" "$CORTE" | grep -q migrations/; then falha "corte traz migracao"; fi
  echo "PACOTE_OK corte $CORTE volta $VOLTA"
}

exigir() { local p; p="$(producao)"; [[ "$p" == "$1" ]] || falha "producao esta em $p, esperado $1"; }

case "${1:-Conferir}" in
  Conferir) pacote; exigir "$LOJA"; git push --dry-run "$REMOTE" "$CORTE:refs/heads/producao"; echo "CONFERIR_OK (nada enviado)" ;;
  Enviar) autorizar ENVIAR-LOJA-2912P; pacote; exigir "$LOJA"; git push "$REMOTE" "$CORTE:refs/heads/producao"; echo "ENVIADO $CORTE" ;;
  Voltar) autorizar VOLTAR-LOJA-2912P; pacote; exigir "$CORTE"; git push "$REMOTE" "$VOLTA:refs/heads/producao"; echo "VOLTOU $VOLTA" ;;
  *) falha "use Conferir, Enviar ou Voltar" ;;
esac
