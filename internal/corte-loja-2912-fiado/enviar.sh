#!/usr/bin/env bash
# Corte 29/12: 74fc9a70 (loja, v27.26.341) + fiado do mesmo cadastro (v27.26.342).
# So envia os SHAs conferidos. Sem modo, ou com Conferir, nada e enviado.
#   bash internal/corte-loja-2912-fiado/enviar.sh Conferir | Enviar | Voltar
# Enviar e Voltar exigem na mesma chamada: AGRO_CONFIRMA (ENVIAR-LOJA-2912F ou VOLTAR-LOJA-2912F),
# AGRO_LOJA_FRASE e AGRO_LOJA_SENHA.
set -euo pipefail

AQUI="$(cd "$(dirname "$0")" && pwd)"
cd "$AQUI/../.."
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="74fc9a704974458506f314ab17bfccee52596f4a"
ARVORE_LOJA="c8a4fa53a0840dd985b7f48e372714ac8fa6a580"
CORTE="b79caa0bda5b79c6fcaef7dee580517d1a7cbd43"
ARVORE_CORTE="d1b60ed9cb40406a8331220f1162a8a9508287c0"
VOLTA="a41441e340a3b6e9def67509d7cbe4bd1d8a4b15"
SENHA_SHA256="524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
REF="refs/cortes/loja-2912-fiado"

falha() { echo "FALHOU: $*"; exit 2; }

autorizar() {
  [[ "${AGRO_CONFIRMA:-}" == "$1" ]] || falha "falta AGRO_CONFIRMA=$1"
  [[ "$(printf %s "${AGRO_LOJA_SENHA:-}" | sha256sum | cut -d' ' -f1)" == "$SENHA_SHA256" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq '(pode|sobe|subir|enviar|manda).*(produ|loja|enviar|subir)' || falha "falta a frase de autorizacao"
}

producao() { git fetch -q "$REMOTE" producao; git rev-parse FETCH_HEAD; }

pacote() {
  producao >/dev/null
  git fetch -q "$AQUI/corte-loja-2912-fiado.bundle" "+$REF-corte:$REF-corte" "+$REF-volta:$REF-volta" || falha "bundle nao importou"
  [[ "$(git rev-parse "$REF-corte")" == "$CORTE" && "$(git rev-parse "$REF-volta")" == "$VOLTA" ]] || falha "SHA do bundle"
  [[ "$(git rev-parse "$CORTE^{tree}")" == "$ARVORE_CORTE" && "$(git rev-parse "$CORTE^")" == "$LOJA" ]] || falha "arvore ou pai do corte"
  [[ "$(git rev-parse "$VOLTA^{tree}")" == "$ARVORE_LOJA" && "$(git rev-parse "$VOLTA^")" == "$CORTE" ]] || falha "arvore ou pai da volta"
  if git diff --name-only "$LOJA" "$CORTE" | grep -q migrations/; then falha "corte traz migracao"; fi
  echo "PACOTE_OK corte $CORTE volta $VOLTA"
}

exigir() { local p; p="$(producao)"; [[ "$p" == "$1" ]] || falha "producao esta em $p, esperado $1"; }

case "${1:-Conferir}" in
  Conferir) pacote; exigir "$LOJA"; git push --dry-run "$REMOTE" "$CORTE:refs/heads/producao"; echo "CONFERIR_OK (nada enviado)" ;;
  Enviar) autorizar ENVIAR-LOJA-2912F; pacote; exigir "$LOJA"; git push "$REMOTE" "$CORTE:refs/heads/producao"; echo "ENVIADO $CORTE" ;;
  Voltar) autorizar VOLTAR-LOJA-2912F; pacote; exigir "$CORTE"; git push "$REMOTE" "$VOLTA:refs/heads/producao"; echo "VOLTOU $VOLTA" ;;
  *) falha "use Conferir, Enviar ou Voltar" ;;
esac
