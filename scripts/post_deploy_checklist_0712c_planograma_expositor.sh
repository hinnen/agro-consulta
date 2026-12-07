#!/usr/bin/env bash
# Pós-deploy loja · PLANOGRAMA-EXPOSITOR · migrate 0163
# Rodar no Shell do Render logo após o build Live.
# Rollback de código NÃO apaga a tabela — dados dos expositores ficam.
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.161"
echo "== VERSION =="
tr -d '[:space:]' < VERSION || true
echo "== migrate 0163 PlanogramaExpositor =="
python manage.py migrate produtos 0163_planograma_expositor --noinput
python manage.py migrate --noinput
python - <<'PY'
import os
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django
django.setup()
from django.db import connection
from produtos.models import PlanogramaExpositor
assert PlanogramaExpositor._meta.db_table in connection.introspection.table_names()
# constraint usuario+nome
names = {c.name for c in PlanogramaExpositor._meta.constraints}
assert "planograma_expositor_usuario_nome_uniq" in names
print("TABLE_OK", PlanogramaExpositor._meta.db_table)
print("POST_DEPLOY_OK")
PY
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
curl -fsS -o /dev/null -w "planograma=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/planograma/" || true
echo "POST_DEPLOY_OK PLANOGRAMA-EXPOSITOR v$VER"
echo "Smoke: Ctrl+F5 /planograma/ · criar expositor · salvar · abrir em outro PC · badge v$VER"
