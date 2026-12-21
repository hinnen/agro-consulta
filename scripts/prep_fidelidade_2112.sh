#!/usr/bin/env bash
# Monta o corte isolado da fidelidade sem QR sobre a loja.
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
  produtos/cliente_cartao_util.py
  produtos/views_cliente_cartao.py
  produtos/templates/produtos/cliente_cartao_portal.html
  produtos/tests_cliente_cartao.py
  scripts/verify_cliente_cartao_path.py
)

tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT

git show "${base}:produtos/urls.py" > "$tmp/urls.py"
python3 - "$tmp/urls.py" <<'PY'
from pathlib import Path
import sys
p = Path(sys.argv[1])
texto = p.read_text(encoding="utf-8")
alvo = """    path(
        'cartao/<str:token>/',
        views_cliente_cartao.cliente_cartao_portal,
        name='cliente_cartao_portal',
    ),
"""
novo = """    path(
        'fidelidade/',
        views_cliente_cartao.cliente_cartao_entrada,
        name='cliente_fidelidade_entrada',
    ),
    path(
        'fidelidade/<str:token>/',
        views_cliente_cartao.cliente_cartao_portal,
        name='cliente_fidelidade_portal',
    ),
    path(
        'cartao/',
        views_cliente_cartao.cliente_cartao_entrada_antiga,
        name='cliente_cartao_entrada',
    ),
    path(
        'cartao/<str:token>/',
        views_cliente_cartao.cliente_cartao_portal,
        name='cliente_cartao_portal',
    ),
"""
if texto.count(alvo) != 1:
    raise SystemExit("urls.py da loja não está no ponto esperado.")
if "fidelidade/" in texto:
    raise SystemExit("A loja já tem /fidelidade/.")
if "bridge/arquivo/" in texto:
    raise SystemExit("urls.py da loja não pode receber rota de outro pacote.")
p.write_text(texto.replace(alvo, novo, 1), encoding="utf-8")
PY

export GIT_INDEX_FILE="$tmp/index"
git read-tree "$base"
for path in "${copy_paths[@]}"; do
  blob="$(git hash-object -w -- "$path")"
  git update-index --add --cacheinfo "100644,$blob,$path"
done
blob_urls="$(git hash-object -w -- "$tmp/urls.py")"
git update-index --add --cacheinfo "100644,$blob_urls,produtos/urls.py"
blob_ver="$(printf '%s\n' "$version" | git hash-object -w --stdin)"
git update-index --add --cacheinfo "100644,$blob_ver,VERSION"

if git diff --cached --name-only "$base" | grep -q migrations; then
  echo "O corte não pode ter migration." >&2
  exit 1
fi
git show ":produtos/urls.py" > "$tmp/urls-corte.py"
if grep -q "bridge/arquivo" "$tmp/urls-corte.py"; then
  echo "O corte levou rota de outro pacote." >&2
  exit 1
fi
if ! grep -q "cartao/<str:token>/" "$tmp/urls-corte.py"; then
  echo "O corte tirou o QR antigo." >&2
  exit 1
fi
if ! grep -q "fidelidade/" "$tmp/urls-corte.py"; then
  echo "O corte não abriu /fidelidade/." >&2
  exit 1
fi

tree="$(git write-tree)"
esperado_arquivos="$(printf '%s\n' VERSION produtos/urls.py "${copy_paths[@]}" | LC_ALL=C sort)"
obtido="$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)"
if [[ "$obtido" != "$esperado_arquivos" ]]; then
  echo "O corte contém arquivos fora do escopo:" >&2
  printf '%s\n' "$obtido" >&2
  exit 1
fi

msg="$(printf '%s\n\n%s\n' "Fidelidade: cliente entra sem QR pelo número do cartão e o WhatsApp" "Corte isolado sobre a loja. QR já impresso em /cartao/<token>/ continua.")"
cand="$(git commit-tree "$tree" -p "$base" -m "$msg")"
echo "PREP_FIDELIDADE_OK base=${base} src=${src} cand=${cand} version=${version}"
echo "Sem push. Sem loja."
