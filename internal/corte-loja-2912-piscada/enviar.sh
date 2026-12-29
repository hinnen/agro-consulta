#!/usr/bin/env bash
# Corte 29/12: bcebf0a5 (loja, v27.26.339) + busca sem piscar e saldo na chave do cadastro (v27.26.341).
# So envia os SHAs conferidos. Sem modo, ou com Conferir, nada e enviado.
#   bash internal/corte-loja-2912-piscada/enviar.sh Conferir | Enviar | Voltar
# Enviar e Voltar exigem na mesma chamada: AGRO_CONFIRMA (ENVIAR-LOJA-2912P ou VOLTAR-LOJA-2912P),
# AGRO_LOJA_FRASE e AGRO_LOJA_SENHA.
# Se a juncao dos saldos ja foi aplicada na loja, desfaca a juncao ANTES do Voltar.
set -euo pipefail

AQUI="$(cd "$(dirname "$0")" && pwd)"
cd "$AQUI/../.."
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="bcebf0a5838ff726bf7a3d0f641d8fe22bf0c6fc"
ARVORE_LOJA="3883a1d8986a0937c0723e9360638688f7cdcdae"
CORTE="74fc9a704974458506f314ab17bfccee52596f4a"
ARVORE_CORTE="c8a4fa53a0840dd985b7f48e372714ac8fa6a580"
VOLTA="e5357016110d1c9249036b1999dd6bc656e67b26"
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
