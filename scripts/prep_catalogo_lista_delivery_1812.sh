#!/usr/bin/env bash
# Gera commit local isolado: Lista Delivery + 4 itens do catálogo (0164/0165).
# Sem push, deploy, checkout ou branch deploy/.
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
  produtos/catalogo_frete.py
  produtos/catalogo_operacao.py
  produtos/catalogo_geo_util.py
  produtos/catalogo_delivery_util.py
  produtos/catalogo_agro.py
  produtos/views_catalogo_delivery.py
  produtos/static/produtos/js/catalogo_delivery.js
  produtos/templates/produtos/catalogo/catalogo_delivery.html
  produtos/templates/produtos/catalogo/catalogo_gestao.html
  produtos/templates/produtos/catalogo/catalogo_pedido_ok.html
  produtos/tests_catalogo_operacao.py
  produtos/entrega_pdv_pendente_util.py
  produtos/rota_entregas_geo.py
  produtos/static/produtos/js/pdv_topbar_layout.js
  produtos/migrations/0165_catalogo_frete_bairro.py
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

python3 - "$base" "$src" <<'PY'
import subprocess, sys
base, src = sys.argv[1], sys.argv[2]

def blob_of(data: bytes) -> str:
    p = subprocess.run(["git", "hash-object", "-w", "--stdin"], input=data, capture_output=True, check=True)
    return p.stdout.decode().strip()

def show(rev, path):
    return subprocess.check_output(["git", "show", f"{rev}:{path}"]).decode()

def put(path, text: str):
    b = blob_of(text.encode())
    subprocess.check_call(["git", "update-index", "--add", "--cacheinfo", f"100644,{b},{path}"])

mig = show(src, "produtos/migrations/0164_catalogo_operacao.py")
old = "('produtos', '0163_planograma_expositor')"
new = "('produtos', '0170_cofrinhos_calc_job')"
if old not in mig:
    sys.exit("0164 da teste sem dependência 0163.")
put("produtos/migrations/0164_catalogo_operacao.py", mig.replace(old, new, 1))

urls = show(base, "produtos/urls.py")
imark = "from . import views_catalogo_delivery\n"
iadd = imark + "from . import views_lista_delivery\n"
if imark not in urls:
    sys.exit("urls.py da base sem views_catalogo_delivery.")
if "views_lista_delivery" in urls:
    sys.exit("urls.py da base já importa views_lista_delivery.")
urls = urls.replace(imark, iadd, 1)
emark = '    path("catalogo/gestao/", views_catalogo_delivery.catalogo_gestao_view, name="catalogo_gestao"),\n'
eadd = emark + '    path("catalogo/api/evento/", views_catalogo_delivery.api_catalogo_evento, name="api_catalogo_evento"),\n'
if emark not in urls:
    sys.exit("urls.py da base sem catalogo/gestao.")
if "api_catalogo_evento" in urls:
    sys.exit("urls.py da base já tem api_catalogo_evento.")
urls = urls.replace(emark, eadd, 1)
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
if "bridge/arquivo" in urls:
    sys.exit("urls.py do corte levou WhatsApp arquivo.")
put("produtos/urls.py", urls)

models = show(base, "produtos/models.py")
m1 = (
    '        help_text="Link colado do Google Maps (casa no satélite).",\n'
    "    )\n"
    "    itens_json = models.JSONField(default=list)\n"
)
m1a = (
    '        help_text="Link colado do Google Maps (casa no satélite).",\n'
    "    )\n"
    "    itens_json = models.JSONField(default=list)\n"
    "    frete_catalogo = models.DecimalField(max_digits=10, decimal_places=2, null=True, blank=True)\n"
)
if m1 not in models:
    sys.exit("models.py da base sem itens_json após maps_url_manual.")
if "frete_catalogo" in models:
    sys.exit("models.py da base já tem frete_catalogo.")
models = models.replace(m1, m1a, 1)
m2 = '    area_entrega = models.CharField(max_length=300, blank=True, default="")\n    endereco_loja = models.CharField(\n'
m2a = (
    '    area_entrega = models.CharField(max_length=300, blank=True, default="")\n'
    "    cobertura_entrega = models.JSONField(default=list, blank=True)\n"
    "    fretes_bairro = models.JSONField(default=dict, blank=True)\n"
    "    endereco_loja = models.CharField(\n"
)
if m2 not in models:
    sys.exit("models.py da base sem area_entrega.")
models = models.replace(m2, m2a, 1)
m3 = "        return out\n\n\nclass CatalogoDeliveryCategoria(models.Model):\n"
m3a = '''        return out


class CatalogoEnvioPedido(models.Model):
    chave = models.CharField(max_length=64, primary_key=True)
    conteudo = models.CharField(max_length=64)
    pedido = models.OneToOneField(PedidoEntrega, null=True, on_delete=models.SET_NULL)


class CatalogoLimiteRequisicao(models.Model):
    chave = models.CharField(max_length=64, primary_key=True)
    janela = models.PositiveBigIntegerField(db_index=True)
    quantidade = models.PositiveIntegerField(default=0)


class CatalogoVisitaDia(models.Model):
    dia = models.DateField()
    visitante = models.CharField(max_length=32)
    visualizacoes = models.PositiveIntegerField(default=0)
    adicoes = models.PositiveIntegerField(default=0)
    iniciados = models.PositiveIntegerField(default=0)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["dia", "visitante"], name="catalogo_visita_dia_uniq"),
        ]


class CatalogoDeliveryCategoria(models.Model):
'''
if m3 not in models:
    sys.exit("models.py da base sem CatalogoDeliveryCategoria.")
if "class CatalogoEnvioPedido" in models:
    sys.exit("models.py da base já tem CatalogoEnvioPedido.")
put("produtos/models.py", models.replace(m3, m3a, 1))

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
print("patched urls+models+0164+cadastro+modal", file=sys.stderr)
PY

blob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --cacheinfo "100644,$blob,VERSION"
git diff --cached --check "$base"

if git diff --cached "$base" -- produtos/urls.py | grep -q bridge/arquivo; then fail 'urls levou WhatsApp.'; fi
if git diff --cached --name-only "$base" | grep -E 'atendimento_whatsapp|0168_merge|0166_fotos|0167_fotos|0169_transfer'; then
  fail 'corte levou arquivo fora do catálogo/lista.'
fi

tree=$(git write-tree)
expected=$(printf '%s\n' VERSION produtos/urls.py produtos/models.py produtos/migrations/0164_catalogo_operacao.py produtos/templates/produtos/produtos_cadastro_erp.html produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html "${copy_paths[@]}" | LC_ALL=C sort)
[[ "$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)" == "$expected" ]] || {
  git diff --name-only "$base" "$tree" >&2
  fail 'O corte contém arquivos fora do escopo.'
}
stamp=2026-12-18T19:20:00+00:00
candidate=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git -c user.name='Agro Consulta' -c user.email='prep@agro-consulta.internal' \
    -c commit.gpgsign=false commit-tree "$tree" -p "$base" \
    -m "Lista Delivery + catálogo frete/GPS/Zap/0164 v$version"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$candidate"
