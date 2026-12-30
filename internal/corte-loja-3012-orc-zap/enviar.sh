#!/usr/bin/env bash
# Corte 30/12: 83027907 (loja, v27.26.343) + botao Enviar Zap no orcamento (v27.26.344).
# So envia os SHAs conferidos. Sem modo, ou com Conferir, nada e enviado.
#   bash internal/corte-loja-3012-orc-zap/enviar.sh Conferir | Enviar | Voltar
# Enviar e Voltar exigem na mesma chamada: AGRO_CONFIRMA (ENVIAR-LOJA-3012Z ou VOLTAR-LOJA-3012Z),
# AGRO_LOJA_FRASE e AGRO_LOJA_SENHA.
set -euo pipefail

AQUI="$(cd "$(dirname "$0")" && pwd)"
cd "$AQUI/../.."
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="83027907d5c699f4af4a41b6613d90e3ef2dc3ee"
ARVORE_LOJA="bb6c814f608331d654696e3babe5a302096cc1fb"
CORTE="41882c148ca12c5540ccda58affe35e4b82bcbd4"
ARVORE_CORTE="41db017ccc76de26de34af288333097453adf31c"
VOLTA="f442d04658937b33e2124f76fb8c9a0d21d656d2"
SENHA_SHA256="524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
REF="refs/cortes/loja-3012-orc-zap"

falha() { echo "FALHOU: $*"; exit 2; }

autorizar() {
  [[ "${AGRO_CONFIRMA:-}" == "$1" ]] || falha "falta AGRO_CONFIRMA=$1"
  [[ "$(printf %s "${AGRO_LOJA_SENHA:-}" | sha256sum | cut -d' ' -f1)" == "$SENHA_SHA256" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq '(pode|sobe|subir|enviar|manda).*(produ|loja|enviar|subir)' || falha "falta a frase de autorizacao"
}

producao() { git fetch -q "$REMOTE" producao; git rev-parse FETCH_HEAD; }

pacote() {
  producao >/dev/null
  git fetch -q "$AQUI/corte-loja-3012-orc-zap.bundle" "+$REF-corte:$REF-corte" "+$REF-volta:$REF-volta" || falha "bundle nao importou"
  [[ "$(git rev-parse "$REF-corte")" == "$CORTE" && "$(git rev-parse "$REF-volta")" == "$VOLTA" ]] || falha "SHA do bundle"
  [[ "$(git rev-parse "$CORTE^{tree}")" == "$ARVORE_CORTE" && "$(git rev-parse "$CORTE^")" == "$LOJA" ]] || falha "arvore ou pai do corte"
  [[ "$(git rev-parse "$VOLTA^{tree}")" == "$ARVORE_LOJA" && "$(git rev-parse "$VOLTA^")" == "$CORTE" ]] || falha "arvore ou pai da volta"
  if git diff --name-only "$LOJA" "$CORTE" | grep -q migrations/; then falha "corte traz migracao"; fi
  echo "PACOTE_OK corte $CORTE volta $VOLTA"
}

exigir() { local p; p="$(producao)"; [[ "$p" == "$1" ]] || falha "producao esta em $p, esperado $1"; }

case "${1:-Conferir}" in
  Conferir) pacote; exigir "$LOJA"; git push --dry-run "$REMOTE" "$CORTE:refs/heads/producao"; echo "CONFERIR_OK (nada enviado)" ;;
  Enviar) autorizar ENVIAR-LOJA-3012Z; pacote; exigir "$LOJA"; git push "$REMOTE" "$CORTE:refs/heads/producao"; echo "ENVIADO $CORTE" ;;
  Voltar) autorizar VOLTAR-LOJA-3012Z; pacote; exigir "$CORTE"; git push "$REMOTE" "$VOLTA:refs/heads/producao"; echo "VOLTOU $VOLTA" ;;
  *) falha "use Conferir, Enviar ou Voltar" ;;
esac
