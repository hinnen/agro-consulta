#!/usr/bin/env bash
# Corte 31/12: 41882c14 (loja, v27.26.344) + catalogo com visual provado, telefone e conferencia (v27.26.345).
# So envia os SHAs conferidos. Sem modo, ou com Conferir, nada e enviado.
#   bash internal/corte-loja-3112-catalogo/enviar.sh Conferir | Enviar | Voltar
# Enviar e Voltar exigem na mesma chamada: AGRO_CONFIRMA (ENVIAR-LOJA-3112C ou VOLTAR-LOJA-3112C),
# AGRO_LOJA_FRASE e AGRO_LOJA_SENHA.
# 0172 cria tabelas. 0173 acrescenta coluna. Voltar o codigo nao apaga tabela nem coluna.
set -euo pipefail

AQUI="$(cd "$(dirname "$0")" && pwd)"
cd "$AQUI/../.."
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="41882c148ca12c5540ccda58affe35e4b82bcbd4"
ARVORE_LOJA="41db017ccc76de26de34af288333097453adf31c"
CORTE="45e5dd92fa90f3d26e7807979d586c1788f2fa0b"
ARVORE_CORTE="9870a020419eec415dd0be3e1f538a879070c554"
VOLTA="272fedad8426a156abf81bf6d0bbe5c000a758ab"
SENHA_SHA256="524e368e5838e16fb35965e1fcf4a3a3b29b07cf17cd06a0d7cfbade926fb1eb"
REF="refs/cortes/loja-3112-catalogo"

falha() { echo "FALHOU: $*"; exit 2; }

autorizar() {
  [[ "${AGRO_CONFIRMA:-}" == "$1" ]] || falha "falta AGRO_CONFIRMA=$1"
  [[ "$(printf %s "${AGRO_LOJA_SENHA:-}" | sha256sum | cut -d' ' -f1)" == "$SENHA_SHA256" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq '(pode|sobe|subir|enviar|manda).*(produ|loja|enviar|subir)' || falha "falta a frase de autorizacao"
}

producao() { git fetch -q "$REMOTE" producao; git rev-parse FETCH_HEAD; }

pacote() {
  producao >/dev/null
  git fetch -q "$AQUI/corte-loja-3112-catalogo.bundle" "+$REF-corte:$REF-corte" "+$REF-volta:$REF-volta" || falha "bundle nao importou"
  [[ "$(git rev-parse "$REF-corte")" == "$CORTE" && "$(git rev-parse "$REF-volta")" == "$VOLTA" ]] || falha "SHA do bundle"
  [[ "$(git rev-parse "$CORTE^{tree}")" == "$ARVORE_CORTE" && "$(git rev-parse "$CORTE^")" == "$LOJA" ]] || falha "arvore ou pai do corte"
  [[ "$(git rev-parse "$VOLTA^{tree}")" == "$ARVORE_LOJA" && "$(git rev-parse "$VOLTA^")" == "$CORTE" ]] || falha "arvore ou pai da volta"
  MIG="$(git diff --name-only "$LOJA" "$CORTE" | grep migrations/ | LC_ALL=C sort | tr '\n' ' ')"
  [[ "$MIG" == "produtos/migrations/0172_delivery_ficha_v2.py produtos/migrations/0173_conferencia_catalogo.py " ]] || falha "migrate $MIG"
  git grep -q '0172_delivery_ficha_v2' "$CORTE" -- produtos/migrations/0173_conferencia_catalogo.py || falha "0173 nao depende da 0172"
  git cat-file -e "$CORTE:produtos/static/produtos/gm/ficha.css" || falha "corte sem visual da ficha"
  git grep -q 'produtos/gm/ficha.css' "$CORTE" -- produtos/templates/produtos/catalogo/catalogo_delivery.html || falha "catalogo sem o visual"
  git grep -q '7.5rem' "$CORTE" -- produtos/static/produtos/gm/ficha.css || falha "falta a folga da granel"
  if git grep -q 'bridge/arquivo' "$CORTE" -- produtos/urls.py && ! git grep -q 'bridge/arquivo' "$LOJA" -- produtos/urls.py; then
    falha "corte levou WhatsApp"
  fi
  echo "PACOTE_OK corte $CORTE volta $VOLTA"
}

exigir() { local p; p="$(producao)"; [[ "$p" == "$1" ]] || falha "producao esta em $p, esperado $1"; }

case "${1:-Conferir}" in
  Conferir) pacote; exigir "$LOJA"; git push --dry-run "$REMOTE" "$CORTE:refs/heads/producao"; echo "CONFERIR_OK (nada enviado)" ;;
  Enviar) autorizar ENVIAR-LOJA-3112C; pacote; exigir "$LOJA"; git push "$REMOTE" "$CORTE:refs/heads/producao"; echo "ENVIADO $CORTE" ;;
  Voltar) autorizar VOLTAR-LOJA-3112C; pacote; exigir "$CORTE"; git push "$REMOTE" "$VOLTA:refs/heads/producao"; echo "VOLTOU $VOLTA" ;;
  *) falha "use Conferir, Enviar ou Voltar" ;;
esac
