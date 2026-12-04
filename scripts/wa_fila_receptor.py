"""Receptor pequeno da Z-API. Fica no ar quando o Django reinicia.

Não liga Evolution nem Baileys. Não grava chave.
Porta padrão 8791 (nunca 8000). Encaminha para o Django deste PC se ele responder.
"""
from __future__ import annotations

import gzip
import hmac
import json
import os
import sys
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from produtos.wa_fila_spool import guardar  # noqa: E402


def _token() -> str:
    return (os.environ.get("AGRO_WA_BRIDGE_TOKEN") or "").strip()


def _django_url() -> str:
    return (
        os.environ.get("AGRO_WA_FILA_DJANGO")
        or "http://127.0.0.1:8011/api/atendimento-whatsapp/zapi/"
    ).strip()


def _autorizado(header: str) -> bool:
    esperado = _token()
    if not esperado or not header:
        return False
    try:
        return hmac.compare_digest(header.strip().encode("utf-8"), esperado.encode("utf-8"))
    except Exception:
        return False


def _encaminhar(corpo: bytes, token: str) -> bool:
    req = urllib.request.Request(
        _django_url(),
        data=corpo,
        headers={
            "Content-Type": "application/json",
            "X-Agro-Wa-Token": token,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return 200 <= int(resp.status) < 300
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return False


class Receptor(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def do_GET(self):
        if self.path.split("?", 1)[0] in ("/saude", "/healthz"):
            self._json(200, {"ok": True})
            return
        self._json(404, {"ok": False})

    def do_POST(self):
        caminho = self.path.split("?", 1)[0]
        if caminho not in ("/", "/zapi", "/api/atendimento-whatsapp/zapi/"):
            self._json(404, {"ok": False})
            return
        token = self.headers.get("X-Agro-Wa-Token") or ""
        if not _autorizado(token):
            self._json(403, {"ok": False, "erro": "sem chave"})
            return
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0 or n > 2_000_000:
            self._json(400, {"ok": False})
            return
        bruto = self.rfile.read(n)
        if (self.headers.get("Content-Encoding") or "").lower() == "gzip" or bruto[:2] == b"\x1f\x8b":
            try:
                bruto = gzip.decompress(bruto)
            except Exception:
                self._json(400, {"ok": False})
                return
        try:
            data = json.loads(bruto.decode("utf-8"))
        except Exception:
            self._json(400, {"ok": False})
            return
        if not isinstance(data, dict):
            self._json(400, {"ok": False})
            return
        ident = guardar(data)
        foi = _encaminhar(json.dumps(data).encode("utf-8"), token)
        self._json(200, {"ok": True, "id": ident, "django": foi})

    def _json(self, status, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def main():
    porta = int(os.environ.get("AGRO_WA_FILA_PORT") or "8791")
    if porta == 8000:
        raise SystemExit("porta 8000 é a loja — use outra")
    ThreadingHTTPServer(("127.0.0.1", porta), Receptor).serve_forever()


if __name__ == "__main__":
    main()
