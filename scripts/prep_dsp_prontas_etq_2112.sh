#!/usr/bin/env bash
# Corte: clique das Prontas + botão Dispenser nas etiquetas, sobre a loja atual.
# Não faz merge da branch teste. Não faz push producao. Não migra. Não sobe loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

base="$(git rev-parse origin/producao)"
esperado="ec2ad155"
if [[ "$base" != ${esperado}* ]]; then
  echo "A base de produção mudou: $base. Refaça o preparo." >&2
  exit 1
fi

src="$(git rev-parse HEAD)"
version="$(tr -d '[:space:]' < VERSION)"
copy_paths=(
  produtos/templates/produtos/dispenser_a6_studio.html
  produtos/static/produtos/dispenser-a6/dispenser.css
  produtos/templates/produtos/produtos_etiquetas.html
  scripts/verify_dsp_impressao_folha_path.py
)

tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT

export GIT_INDEX_FILE="$tmp/index"
git read-tree "$base"
for path in "${copy_paths[@]}"; do
  blob="$(git hash-object -w -- "$path")"
  git update-index --add --cacheinfo "100644,$blob,$path"
done
blob_ver="$(printf '%s\n' "$version" | git hash-object -w --stdin)"
git update-index --add --cacheinfo "100644,$blob_ver,VERSION"

if git diff --cached --name-only "$base" | grep -q migrations; then
  echo "O corte não pode ter migration." >&2
  exit 1
fi

git show ":produtos/templates/produtos/dispenser_a6_studio.html" > "$tmp/studio.html"
git show ":produtos/static/produtos/dispenser-a6/dispenser.css" > "$tmp/dispenser.css"
git show ":produtos/templates/produtos/produtos_etiquetas.html" > "$tmp/etq.html"

if ! grep -q 'data-tab="prontas"' "$tmp/studio.html"; then
  echo "O corte não levou a aba Prontas." >&2
  exit 1
fi
if ! grep -q 'applyFolhaModel(n, loadFolhas()\[n\])' "$tmp/studio.html"; then
  echo "O corte não levou o clique que lê a folha na hora." >&2
  exit 1
fi
if ! grep -q 'createElement("div")' "$tmp/studio.html" || ! grep -q 'dsp-gal-item is-custom' "$tmp/studio.html"; then
  echo "O corte não tirou o botão dentro de botão da miniatura." >&2
  exit 1
fi
if ! grep -q "fotosParaRestaurar = \[\]" "$tmp/studio.html"; then
  echo "O corte não limpa a restauração da foto no clique." >&2
  exit 1
fi
if ! grep -q "dsp-print-sheet" "$tmp/dispenser.css" || ! grep -q "pointer-events: none" "$tmp/dispenser.css"; then
  echo "O corte não levou a folha A4 sem comer o clique." >&2
  exit 1
fi
if ! grep -q "dispenser_a6_studio" "$tmp/etq.html" || ! grep -q "Dispenser" "$tmp/etq.html"; then
  echo "O corte não levou o botão Dispenser nas etiquetas." >&2
  exit 1
fi
if grep -q "pdv_wizard.js" <<<"$(git diff --cached --name-only "$base")"; then
  echo "O corte não pode levar o catálogo do PDV." >&2
  exit 1
fi

tree="$(git write-tree)"
esperado_arquivos="$(printf '%s\n' VERSION "${copy_paths[@]}" | LC_ALL=C sort)"
obtido="$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)"
if [[ "$obtido" != "$esperado_arquivos" ]]; then
  echo "O corte contém arquivos fora do escopo:" >&2
  printf '%s\n' "$obtido" >&2
  exit 1
fi

msg="$(printf '%s\n\n%s\n' \
  "Loja: clique das Prontas do dispenser + botão nas etiquetas" \
  "Corte sobre a loja atual. Sem o restante do teste. Sem migrate.")"
cand="$(git commit-tree "$tree" -p "$base" -m "$msg")"
echo "PREP_DSP_PRONTAS_ETQ_OK base=${base} src=${src} cand=${cand} version=${version}"
echo "Sem push producao. Sem loja."
