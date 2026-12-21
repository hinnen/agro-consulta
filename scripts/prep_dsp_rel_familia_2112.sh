#!/usr/bin/env bash
# Corte: fundo/moldura do dispenser + relatórios somam granel/pacote no saco.
# Sobre a loja v27.26.307. Não faz merge da teste. Não faz push producao. Sem migrate.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

base="$(git rev-parse origin/producao)"
esperado="8ca41f84"
if [[ "$base" != ${esperado}* ]]; then
  echo "A base de produção mudou: $base. Refaça o preparo." >&2
  exit 1
fi

src="$(git rev-parse HEAD)"
version="$(tr -d '[:space:]' < VERSION)"
copy_paths=(
  produtos/templates/produtos/dispenser_a6_studio.html
  produtos/tests_dispenser_prontas_loja.py
  scripts/verify_dsp_impressao_folha_path.py
  scripts/verify_dsp_prontas_loja_click.py
  produtos/compras_familia_folha_util.py
  produtos/relatorios_central_views.py
  produtos/relatorios_familia_util.py
  produtos/relatorios_vendas_util.py
  produtos/static/produtos/js/vendas_grupo_table.js
  produtos/templates/produtos/includes/relatorios_help_agents.html
  produtos/tests_relatorios_central_filtros.py
  produtos/tests_relatorios_familia.py
  produtos/vendas_grupo_table.py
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
if ! grep -q 'setBrandBg(sheet.brandBg)' "$tmp/studio.html" || ! grep -q 'setBrandBorder(sheet.brandBorder)' "$tmp/studio.html"; then
  echo "O corte não levou fundo/moldura da folha." >&2
  exit 1
fi
if grep -q "pdv_wizard.js" <<<"$(git diff --cached --name-only "$base")"; then
  echo "O corte não pode levar o catálogo do PDV." >&2
  exit 1
fi
if git diff --cached --name-only "$base" | grep -qiE 'whatsapp|evolution|zap'; then
  echo "O corte não pode levar Zap." >&2
  exit 1
fi

git show ":produtos/relatorios_familia_util.py" > "$tmp/fam.py"
if ! grep -q "somar_composicao_nas_vendas" "$tmp/fam.py"; then
  echo "O corte não levou a soma de composição." >&2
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
  "Loja: dispenser fundo/moldura + relatórios somam no saco" \
  "Corte único sobre a loja v27.26.307. Sem o restante do teste. Sem Zap. Sem catálogo PDV.")"
cand="$(git commit-tree "$tree" -p "$base" -m "$msg")"
echo "PREP_DSP_REL_FAMILIA_OK base=${base} src=${src} cand=${cand} version=${version}"
echo "Sem push producao. Sem loja."
