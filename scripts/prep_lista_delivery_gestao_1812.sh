#!/usr/bin/env bash
# Gera commit local isolado: Lista do Delivery (Gestão). Sem push, deploy ou checkout.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=ec7e237fcdae9106aa12b724dae0d9c1b112bad7
src=$(git rev-parse HEAD)
version=27.26.244
ref=refs/heads/producao
copy_paths=(
  produtos/lista_delivery_util.py
  produtos/views_lista_delivery.py
  produtos/templates/produtos/produtos_lista_delivery.html
  produtos/tests_lista_delivery.py
)
fail() { printf '%s\n' "$*" >&2; exit 1; }
remote_base() { git ls-remote --exit-code origin "$ref" | cut -f1; }

[[ $# == 0 ]] || fail 'Somente preparo local: nenhum argumento é aceito.'
[[ "$(remote_base)" == "$base" ]] || fail 'A base de produção mudou: refaça o preparo.'
git cat-file -e "$base^{commit}"
git cat-file -e "$src^{commit}"
for p in "${copy_paths[@]}"; do
  [[ -f "$p" ]] || fail "Falta $p no HEAD."
done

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

def blob_of(data: bytes) -> str:
    p = subprocess.run(["git", "hash-object", "-w", "--stdin"], input=data, capture_output=True, check=True)
    return p.stdout.decode().strip()

def show(rev, path):
    return subprocess.check_output(["git", "show", f"{rev}:{path}"]).decode()

def put(path, text: str):
    b = blob_of(text.encode())
    subprocess.check_call(["git", "update-index", "--add", "--cacheinfo", f"100644,{b},{path}"])

urls = show(base, "produtos/urls.py")
imark = "from . import views_catalogo_delivery\n"
iadd = imark + "from . import views_lista_delivery\n"
if imark not in urls:
    sys.exit("urls.py da base sem views_catalogo_delivery.")
if "views_lista_delivery" in urls:
    sys.exit("urls.py da base já importa views_lista_delivery.")
urls = urls.replace(imark, iadd, 1)
umark = "    path('produtos/gestao/', views.produtos_gestao_view, name='produtos_gestao'),\n"
uadd = umark + (
    "    path(\n"
    "        'produtos/gestao/delivery/',\n"
    "        views_lista_delivery.produtos_lista_delivery_view,\n"
    "        name='produtos_lista_delivery',\n"
    "    ),\n"
    "    path(\n"
    "        'api/produtos/gestao/delivery/lista/',\n"
    "        views_lista_delivery.api_lista_delivery,\n"
    "        name='api_lista_delivery',\n"
    "    ),\n"
    "    path(\n"
    "        'api/produtos/gestao/delivery/patch/',\n"
    "        views_lista_delivery.api_lista_delivery_patch,\n"
    "        name='api_lista_delivery_patch',\n"
    "    ),\n"
    "    path(\n"
    "        'api/produtos/gestao/delivery/grupo/',\n"
    "        views_lista_delivery.api_lista_delivery_grupo,\n"
    "        name='api_lista_delivery_grupo',\n"
    "    ),\n"
)
if umark not in urls:
    sys.exit("urls.py da base sem produtos/gestao/.")
if "produtos/gestao/delivery/" in urls:
    sys.exit("urls.py da base já tem gestao/delivery.")
urls = urls.replace(umark, uadd, 1)
if "api_catalogo_evento" in urls:
    sys.exit("urls.py do corte levou catálogo evento.")
if "bridge/arquivo" in urls:
    sys.exit("urls.py do corte levou WhatsApp arquivo.")
put("produtos/urls.py", urls)

cad = show(base, "produtos/templates/produtos/produtos_cadastro_erp.html")
cmark = '      <div class="flex flex-wrap items-center gap-2 shrink-0 ml-auto">\n        <button type="button" id="btn-cadastro-ajuda"'
cadd = (
    '      <div class="flex flex-wrap items-center gap-2 shrink-0 ml-auto">\n'
    '        <a href="{% url \'produtos_lista_delivery\' %}" class="inline-flex items-center justify-center min-h-[44px] px-4 rounded-xl text-xs font-black uppercase bg-emerald-600 hover:bg-emerald-700 text-white border-2 border-emerald-800 shadow-sm">Lista do Delivery</a>\n'
    '        <button type="button" id="btn-cadastro-ajuda"'
)
if cmark not in cad:
    sys.exit("cadastro_erp.html da base sem o ponto do botão.")
if "produtos_lista_delivery" in cad:
    sys.exit("cadastro_erp.html da base já tem o botão.")
put("produtos/templates/produtos/produtos_cadastro_erp.html", cad.replace(cmark, cadd, 1))

modal = show(base, "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html")
m1 = "    limparStatusModalSalvo();\n    modalEdit.classList.add('hidden');\n  }"
m1a = (
    "    limparStatusModalSalvo();\n"
    "    modalEdit.classList.add('hidden');\n"
    "    try {\n"
    "      var nxt = String(new URLSearchParams(window.location.search || '').get('next') || '').trim();\n"
    "      if (nxt.indexOf('/produtos/gestao/delivery') === 0) {\n"
    "        window.location.href = nxt;\n"
    "      }\n"
    "    } catch (eNext) { /* ignore */ }\n"
    "  }"
)
if m1 not in modal:
    sys.exit("modal: ponto fecharModal não encontrado.")
modal = modal.replace(m1, m1a, 1)
m2 = (
    "        document.documentElement.classList.add('agro-cadastro-embed-nota');\n"
    "      }\n"
    "      if (qs.get('novo') === '1' && typeof window.abrirModalProduto === 'function') {"
)
m2a = (
    "        document.documentElement.classList.add('agro-cadastro-embed-nota');\n"
    "      }\n"
    "      var abrirPid = String(qs.get('abrir') || '').trim();\n"
    "      if (abrirPid && typeof window.abrirModalProduto === 'function') {\n"
    "        window.abrirModalProduto({ id: abrirPid });\n"
    "        if (String(qs.get('aba') || '').trim() === 'delivery') {\n"
    "          var tabDl = document.querySelector('.tab-btn[data-tab=\"tab-delivery\"]');\n"
    "          if (tabDl) tabDl.click();\n"
    "        }\n"
    "        var uAbrir = new URL(window.location.href);\n"
    "        uAbrir.searchParams.delete('abrir');\n"
    "        uAbrir.searchParams.delete('aba');\n"
    "        window.history.replaceState({}, '', uAbrir.pathname + uAbrir.search + uAbrir.hash);\n"
    "      }\n"
    "      if (qs.get('novo') === '1' && typeof window.abrirModalProduto === 'function') {"
)
if m2 not in modal:
    sys.exit("modal: ponto ?abrir= não encontrado.")
if "qs.get('abrir')" in modal:
    sys.exit("modal da base já abre por ?abrir=.")
put("produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html", modal.replace(m2, m2a, 1))

agro = show(base, "produtos/catalogo_agro.py")
amark = (
    '    ce = ov.cadastro_extras if ov and isinstance(ov.cadastro_extras, dict) else {}\n'
    '    row["cadastro_extras"] = dict(ce) if ce else {}\n'
)
aadd = (
    '    ce = ov.cadastro_extras if ov and isinstance(ov.cadastro_extras, dict) else {}\n'
    '    ce = dict(ce) if ce else {}\n'
    '    if isinstance(ce.get("delivery"), dict):\n'
    '        from produtos.catalogo_delivery_util import anexar_nomes_embalagens_delivery\n'
    '\n'
    '        ce["delivery"] = anexar_nomes_embalagens_delivery(ce.get("delivery"))\n'
    '    row["cadastro_extras"] = ce\n'
)
if amark not in agro:
    sys.exit("catalogo_agro.py da base sem o ponto cadastro_extras.")
if "anexar_nomes_embalagens_delivery" in agro:
    sys.exit("catalogo_agro.py da base já anexa nomes.")
put("produtos/catalogo_agro.py", agro.replace(amark, aadd, 1))

util = show(base, "produtos/catalogo_delivery_util.py")
if "def anexar_nomes_embalagens_delivery" in util:
    sys.exit("catalogo_delivery_util da base já tem anexar_nomes.")
umark2 = "def rotulo_embalagem_padrao("
fn = '''def anexar_nomes_embalagens_delivery(delivery: dict | None) -> dict:
    """Preenche nome do produto em cada embalagem (mesmo dado do cadastro)."""
    if not isinstance(delivery, dict):
        return {}
    out = dict(delivery)
    embs = out.get("embalagens")
    if not isinstance(embs, list) or not embs:
        return out
    ids: list[str] = []
    for e in embs:
        if not isinstance(e, dict):
            continue
        pid = str(e.get("produto_id") or e.get("id") or "").strip()[:64]
        if pid:
            ids.append(pid)
    if not ids:
        return out
    ovs = {
        str(o.produto_externo_id): o
        for o in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=ids).only(
            "produto_externo_id", "nome"
        )
    }
    pgs = {
        str(p.produto_externo_id): p
        for p in Produto.objects.filter(produto_externo_id__in=ids).only("produto_externo_id", "nome")
    }
    novos = []
    for e in embs:
        if not isinstance(e, dict):
            continue
        row = dict(e)
        eid = str(row.get("produto_id") or row.get("id") or "").strip()[:64]
        if not str(row.get("nome") or "").strip():
            ov = ovs.get(eid)
            pg = pgs.get(eid)
            row["nome"] = ((ov.nome if ov else "") or (pg.nome if pg else "") or "").strip()
        novos.append(row)
    out["embalagens"] = novos
    return out


'''
idx = util.find(umark2)
if idx < 0:
    sys.exit("catalogo_delivery_util da base sem rotulo_embalagem_padrao.")
put("produtos/catalogo_delivery_util.py", util[:idx] + fn + util[idx:])
print("patched urls+cadastro+modal+agro+util", file=sys.stderr)
PY

blob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --cacheinfo "100644,$blob,VERSION"
git diff --cached --check "$base"

if git diff --cached "$base" -- produtos/urls.py | grep -q catalogo/api/evento; then fail 'urls levou catálogo.'; fi
if git diff --cached "$base" -- produtos/urls.py | grep -q bridge/arquivo; then fail 'urls levou WhatsApp.'; fi
if git diff --cached --name-only "$base" | grep migrations; then fail 'corte tem migrate.'; fi

tree=$(git write-tree)
expected=$(printf '%s\n' VERSION produtos/urls.py produtos/catalogo_agro.py produtos/catalogo_delivery_util.py produtos/templates/produtos/produtos_cadastro_erp.html produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html "${copy_paths[@]}" | LC_ALL=C sort)
[[ "$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)" == "$expected" ]] || {
  git diff --name-only "$base" "$tree" >&2
  fail 'O corte contém arquivos fora do escopo.'
}
stamp=2026-12-18T22:10:00+00:00
candidate=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git -c user.name='Agro Consulta' -c user.email='prep@agro-consulta.internal' \
    -c commit.gpgsign=false commit-tree "$tree" -p "$base" \
    -m "Lista do Delivery no Cadastro produtos v$version"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$candidate"
