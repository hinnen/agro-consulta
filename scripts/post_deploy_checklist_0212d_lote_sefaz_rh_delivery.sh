#!/usr/bin/env bash
# Pós-deploy 02/12d — migrate 0161 + smokes leves (Render Shell).
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(dirname "$0")/.."
VER="27.26.134"
echo "== VERSION =="
tr -d '[:space:]' < VERSION || true
echo "== migrate 0161 EntradaNfeConfigAgro =="
python manage.py migrate produtos 0161 --noinput
python - <<'PY'
import os, django
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
django.setup()
from produtos.models import EntradaNfeConfigAgro
from produtos.nfe_entrada_util import obter_entrada_nfe_config, entrada_nfe_confiar_ean_opcional_caixa
from pathlib import Path
from produtos.sefaz_ssl_util import sefaz_requests_verify
cfg = obter_entrada_nfe_config()
print("config_pk", cfg.pk, "confiar", entrada_nfe_confiar_ean_opcional_caixa(cfg))
assert EntradaNfeConfigAgro.objects.count() >= 1
assert Path("produtos/certs/icpbrasil/ISRG-Root-YR.pem").is_file()
v = sefaz_requests_verify()
assert isinstance(v, str) and Path(v).is_file()
print("sefaz_bundle_ok", v)
print("POST_DEPLOY_OK")
PY
echo "POST_DEPLOY_OK lote 02/12d v$VER"
echo "Smoke: Ctrl+F5 · SEFAZ Ciência · RH Imprimir folha (margens Nenhuma) · Delivery inativo · NF F11 EAN Off"
