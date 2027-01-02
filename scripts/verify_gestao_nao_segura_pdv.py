"""
Prova: com 1 processo e threads, o PDV responde enquanto a Gestão abre.

Sobe o mesmo tipo de processo da loja (1 worker). Sem threads, a Gestão
segura a fila. Com threads, /healthz e /pdv/ não esperam a Gestão terminar.

Uso (Postgres local 127.0.0.1, DATABASE_URL já no ambiente ou .env):
  python scripts/verify_gestao_nao_segura_pdv.py
"""
from __future__ import annotations

import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import http.cookiejar
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HOST = "127.0.0.1"
PORT_SYNC = 8011
PORT_THREADS = 8012
USER = os.environ.get("AGRO_PROVA_USER", "teste")
PASSWORD = os.environ.get("AGRO_PROVA_SENHA", "teste123")


def _python() -> str:
    return sys.executable


def _wait_health(port: int, timeout: float = 25.0) -> None:
    t0 = time.perf_counter()
    last = None
    while time.perf_counter() - t0 < timeout:
        try:
            with urllib.request.urlopen(f"http://{HOST}:{port}/healthz", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception as exc:
            last = exc
        time.sleep(0.15)
    raise RuntimeError(f"gunicorn {port} não subiu: {last}")


def _start(port: int, threads: int | None) -> subprocess.Popen:
    cmd = [
        _python(),
        "-m",
        "gunicorn",
        "config.wsgi:application",
        "--bind",
        f"{HOST}:{port}",
        "--workers",
        "1",
        "--timeout",
        "180",
        "--access-logfile",
        "-",
        "--error-logfile",
        "-",
    ]
    if threads:
        cmd.extend(["--threads", str(threads)])
    env = os.environ.copy()
    env.pop("DATABASE_URL", None)
    proc = subprocess.Popen(
        cmd,
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _wait_health(port)
    return proc


def _stop(proc: subprocess.Popen) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=4)


def _opener(port: int):
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    login_url = f"http://{HOST}:{port}/entrar/"
    opener.open(login_url, timeout=30).read()
    csrf = next(c.value for c in cj if c.name == "csrftoken")
    data = urllib.parse.urlencode(
        {
            "username": USER,
            "password": PASSWORD,
            "csrfmiddlewaretoken": csrf,
        }
    ).encode()
    req = urllib.request.Request(login_url, data=data, headers={"Referer": login_url})
    opener.open(req, timeout=30).read()
    return opener


def _get(opener, port: int, path: str, timeout: float = 60.0):
    t0 = time.perf_counter()
    resp = opener.open(f"http://{HOST}:{port}{path}", timeout=timeout)
    body = resp.read()
    return resp.status, time.perf_counter() - t0, len(body)


def _durante(opener, port: int, dash_path: str, ping_path: str):
    dash = {}
    pings: list[float] = []

    def run_dash():
        dash["res"] = _get(opener, port, dash_path)

    th = threading.Thread(target=run_dash)
    th.start()
    time.sleep(0.01)
    while th.is_alive():
        pings.append(_get(opener, port, ping_path)[1])
        time.sleep(0.005)
    th.join()
    return dash["res"], pings


def _medir(port: int, threads: int | None) -> dict:
    proc = _start(port, threads)
    try:
        opener = _opener(port)
        solo_dash = _get(opener, port, "/dashboard/gerencial/")
        solo_home = _get(opener, port, "/")
        solo_pdv = _get(opener, port, "/pdv/")
        solo_hz = _get(opener, port, "/healthz")
        dash, hz = _durante(opener, port, "/dashboard/gerencial/", "/healthz")
        dash2, pdv = _durante(opener, port, "/", "/pdv/")
        return {
            "solo_dash": solo_dash,
            "solo_home": solo_home,
            "solo_pdv": solo_pdv,
            "solo_hz": solo_hz,
            "dash": dash,
            "hz": hz,
            "dash2": dash2,
            "pdv": pdv,
        }
    finally:
        _stop(proc)


def _resumo(nome: str, bloco: dict) -> None:
    hz = bloco["hz"]
    pdv = bloco["pdv"]
    print(
        f"{nome}: Gestão {bloco['dash'][1]:.3f}s/{bloco['dash'][2]} B · "
        f"/ {bloco['dash2'][1]:.3f}s · "
        f"healthz no meio n={len(hz)} max={max(hz):.3f}s med={statistics.median(hz):.3f}s · "
        f"PDV no meio n={len(pdv)} max={max(pdv):.3f}s med={statistics.median(pdv):.3f}s"
    )


def main() -> int:
    os.chdir(ROOT)
    print("prova Gestão vs PDV · banco local · 1 worker")
    sync = _medir(PORT_SYNC, None)
    _resumo("sem threads", sync)
    thr = _medir(PORT_THREADS, 4)
    _resumo("com threads", thr)

    falhas = []
    if sync["dash"][0] != 200 or sync["solo_home"][0] != 200:
        falhas.append("Gestão não abriu no processo sem threads")
    if thr["dash"][0] != 200 or thr["solo_home"][0] != 200:
        falhas.append("Gestão não abriu no processo com threads")
    if sync["dash"][2] < 100_000:
        falhas.append("HTML da Gestão menor que o esperado")

    # Sem threads, o ping espera quase o tempo da Gestão.
    if sync["hz"] and max(sync["hz"]) < sync["dash"][1] * 0.45:
        falhas.append("sem threads o healthz não ficou na fila como a loja")

    # Com threads, o PDV e o healthz não podem esperar a Gestão inteira.
    dash_t = max(thr["dash"][1], thr["dash2"][1], 0.05)
    if not thr["hz"] or max(thr["hz"]) > max(0.08, dash_t * 0.45):
        falhas.append(
            f"com threads o healthz ainda esperou {max(thr['hz']) if thr['hz'] else 'nada'}"
        )
    if not thr["pdv"] or max(thr["pdv"]) > max(0.20, dash_t * 0.70):
        falhas.append(
            f"com threads o PDV ainda esperou {max(thr['pdv']) if thr['pdv'] else 'nada'}"
        )
    if len(thr["hz"]) < 2:
        falhas.append("com threads o healthz não chegou a responder durante a Gestão")

    if falhas:
        print("FALHOU:")
        for f in falhas:
            print(" -", f)
        return 1
    print("OK: PDV respondeu enquanto a Gestão abria.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
