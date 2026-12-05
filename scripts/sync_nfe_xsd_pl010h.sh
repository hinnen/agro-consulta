#!/usr/bin/env bash
# Republica o pacote PL 010h (NT 2026.005 gTribSN/cAtivSN) em produtos/schemas/nfe/PL_010h/
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEST="$ROOT/produtos/schemas/nfe/PL_010h"
API="https://api.github.com/repos/nfephp-org/sped-nfe/contents/schemes/PL_010h?ref=master"
rm -rf "$DEST"
mkdir -p "$DEST"
curl -fsSL -o /tmp/pl010h_index.json "$API"
python3 << PY
import json, subprocess, os, concurrent.futures
dest = "$DEST"
items = [
    i for i in json.load(open("/tmp/pl010h_index.json"))
    if i.get("type") == "file" and str(i.get("name") or "").endswith(".xsd")
]

def one(item):
    out = os.path.join(dest, item["name"])
    subprocess.run(["curl", "-fsSL", "-o", out, item["download_url"]], check=True)
    return item["name"]

with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
    list(ex.map(one, items))
print(len(os.listdir(dest)), "arquivos em", dest)
PY
echo "OK sync PL_010h"
