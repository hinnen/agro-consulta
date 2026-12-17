#!/usr/bin/env bash
# Gera um commit local e isolado (foto colar + cofrinhos). Não faz push, deploy nem checkout.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=6504e6d1a77e872a53e64df75fbc701a9add12d1
src=$(git rev-parse HEAD)
version=$(tr -d ' \n' < VERSION)
ref=refs/heads/producao
copy_paths=(
  produtos/cofrinho_calc_job_util.py
  produtos/management/commands/processar_calculo_cofrinhos_repasse.py
  produtos/migrations/0170_cofrinhos_calc_job.py
  produtos/relatorios_vendas_util.py
  produtos/repasse_vila_util.py
  produtos/static/produtos/js/pdv_repasse_vila.js
  produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
  produtos/templates/produtos/partials/pdv/repasse_vila_overlay.html
  produtos/views_repasse_vila.py
  scripts/verify_cofrinho_calc_job_path.py
  scripts/verify_foto_pdv.py
  scripts/verify_repasse_vila_path.py
)
fail() { printf '%s\n' "$*" >&2; exit 1; }
remote_base() { git ls-remote --exit-code origin "$ref" | cut -f1; }

[[ $# == 0 ]] || fail 'Somente preparo local: nenhum argumento é aceito.'
[[ "$(remote_base)" == "$base" ]] || fail 'A base de produção mudou: refaça o preparo.'
git cat-file -e "$base^{commit}"
git cat-file -e "$src^{commit}"

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export GIT_INDEX_FILE="$tmp/index"
git read-tree "$base"

for p in "${copy_paths[@]}"; do
  blob=$(git hash-object -w -- "$p")
  git update-index --add --cacheinfo "100644,$blob,$p"
done

python3 - "$base" <<'PY'
import subprocess, sys
base = sys.argv[1]

def blob_of(path, data: bytes) -> str:
    p = subprocess.run(["git", "hash-object", "-w", "--stdin"], input=data, capture_output=True, check=True)
    return p.stdout.decode().strip()

def show(rev, path):
    return subprocess.check_output(["git", "show", f"{rev}:{path}"])

models = show(base, "produtos/models.py").decode()
mark = (
    '            "Só aviso — não bloqueia. Prioridade: Salário → Vila Elias → Centro."\n'
    "        ),\n"
    "    )\n"
    "    atualizado_em"
)
add = (
    '            "Só aviso — não bloqueia. Prioridade: Salário → Vila Elias → Centro."\n'
    "        ),\n"
    "    )\n"
    '    cofrinhos_status = models.CharField(max_length=16, blank=True, default="idle")\n'
    "    cofrinhos_pedido_em = models.DateTimeField(null=True, blank=True)\n"
    "    cofrinhos_iniciado_em = models.DateTimeField(null=True, blank=True)\n"
    "    cofrinhos_atualizado_em = models.DateTimeField(null=True, blank=True)\n"
    '    cofrinhos_erro = models.CharField(max_length=240, blank=True, default="")\n'
    "    cofrinho_resumo = models.JSONField(default=dict, blank=True)\n"
    "    cofre_vila_elias_resumo = models.JSONField(default=dict, blank=True)\n"
    "    atualizado_em"
)
if mark not in models:
    sys.exit("models.py da base não tem o ponto de inserção dos 7 campos.")
if "cofrinhos_status" in models:
    sys.exit("models.py da base já tem cofrinhos_status.")
models2 = models.replace(mark, add, 1)
b = blob_of("produtos/models.py", models2.encode())
subprocess.check_call(["git", "update-index", "--cacheinfo", f"100644,{b},produtos/models.py"])

urls = show(base, "produtos/urls.py").decode()
umark = "    path('api/repasse-vila/transferir-caixa/', views_repasse_vila.api_transferencia_caixa_lojas, name='api_transferencia_caixa_lojas'),\n"
uadd = umark + (
    "    path(\n"
    "        'api/repasse-vila/cofrinhos/status/',\n"
    "        views_repasse_vila.api_repasse_vila_cofrinhos_status,\n"
    "        name='api_repasse_vila_cofrinhos_status',\n"
    "    ),\n"
    "    path(\n"
    "        'api/repasse-vila/cofrinhos/atualizar/',\n"
    "        views_repasse_vila.api_repasse_vila_cofrinhos_atualizar,\n"
    "        name='api_repasse_vila_cofrinhos_atualizar',\n"
    "    ),\n"
)
if umark not in urls:
    sys.exit("urls.py da base não tem transferir-caixa.")
if "cofrinhos/status/" in urls:
    sys.exit("urls.py da base já tem cofrinhos/status.")
urls2 = urls.replace(umark, uadd, 1)
if "api_catalogo_evento" in urls2 and "api_catalogo_evento" not in urls:
    sys.exit("urls.py do corte levou rota de catálogo.")
if "bridge/arquivo" in urls2 and "bridge/arquivo" not in urls:
    sys.exit("urls.py do corte levou rota de WhatsApp.")
b2 = blob_of("produtos/urls.py", urls2.encode())
subprocess.check_call(["git", "update-index", "--cacheinfo", f"100644,{b2},produtos/urls.py"])
print("patched models+urls", file=sys.stderr)
PY

blob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --cacheinfo "100644,$blob,VERSION"
git diff --cached --check "$base"

models_chg=$(git diff --cached --numstat "$base" -- produtos/models.py | awk '{print $1+$2}')
[[ "${models_chg:-0}" -lt 40 ]] || fail "models.py do corte está grande demais ($models_chg)."
if git diff --cached "$base" -- produtos/urls.py | grep -q catalogo/api/evento; then fail 'urls levou catálogo.'; fi
if git diff --cached "$base" -- produtos/urls.py | grep -q bridge/arquivo; then fail 'urls levou WhatsApp.'; fi
if git diff --cached "$base" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html | grep -q onPasteFoto; then :; else fail 'modal sem cola Ctrl+V.'; fi

tree=$(git write-tree)
expected=$(printf '%s\n' VERSION produtos/models.py produtos/urls.py "${copy_paths[@]}" | LC_ALL=C sort)
[[ "$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)" == "$expected" ]] || {
  git diff --name-only "$base" "$tree" >&2
  fail 'O corte contém arquivos fora do escopo.'
}
stamp=$(git show -s --format=%cI "$src")
candidate=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git -c user.name='Agro Consulta' -c user.email='prep@agro-consulta.invalid' \
    -c commit.gpgsign=false commit-tree "$tree" -p "$base" \
    -m "Lote 17/12: colar foto no cadastro + cofrinhos só no botão v$version"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$candidate"
