#!/usr/bin/env bash
# Monta o corte isolado da borda e da linha de corte do dispenser.
# Não faz merge da branch teste. Não faz push. Não migra. Não sobe loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

base="$(git rev-parse origin/producao)"
esperado="4c7cd32d"
if [[ "$base" != ${esperado}* ]]; then
  echo "A base de produção mudou: $base. Refaça o preparo." >&2
  exit 1
fi

src="$(git rev-parse HEAD)"
version="$(tr -d '[:space:]' < VERSION)"
copy_paths=(
  produtos/templates/produtos/dispenser_a6_studio.html
  produtos/static/produtos/dispenser-a6/dispenser.css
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
if ! grep -q 'id="dspPrintBorda"' "$tmp/studio.html" || ! grep -q 'id="dspPrintCorte"' "$tmp/studio.html"; then
  echo "O corte não levou as marcas da folha." >&2
  exit 1
fi
if grep -q "fidelidade/" "$tmp/studio.html"; then
  echo "O corte misturou outro pacote." >&2
  exit 1
fi
if ! grep -q "dsp-corte-v" "$tmp/dispenser.css" || ! grep -q "tem-borda" "$tmp/dispenser.css"; then
  echo "O corte não levou a linha nem a borda." >&2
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

msg="$(printf '%s\n\n%s\n' "Dispenser: borda e linha para cortar na folha A4" "Corte isolado sobre a loja. Sem o restante do teste.")"
cand="$(git commit-tree "$tree" -p "$base" -m "$msg")"
echo "PREP_DSP_MARCAS_OK base=${base} src=${src} cand=${cand} version=${version}"
echo "Sem push. Sem loja."
