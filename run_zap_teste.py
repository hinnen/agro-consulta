"""Sobe o Zap Teste neste PC, no disco E:. Nao mexe na loja nem na sessao dela."""
import os
import re
import secrets
import sys
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

TEST_SCHEMA = "zapteste_renan_20261216"
TEST_AUTH_DIR = "auth-zap-teste-renan-20261216"


def _aplicar_zapi_ensaio_local(base: Path) -> None:
    """Credenciais Z-API Omni só neste PC (botões loja/Pix). Não vai pro Git."""
    fp = base / "whatsapp_atendimento" / ".env.zapi-omni"
    if not fp.is_file():
        return
    mapa = {
        "ZAPI_OMNI_CHANNEL": "AGRO_WA_ZAPI_CHANNEL",
        "ZAPI_OMNI_SECRET": "AGRO_WA_ZAPI_SECRET",
        "ZAPI_OMNI_KEYS": "AGRO_WA_ZAPI_SECRET",
        "ZAPI_OMNI_TOKEN": "AGRO_WA_ZAPI_INSTANCE_TOKEN",
    }
    for line in fp.read_text(encoding="utf-8-sig").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        chave = k.strip()
        valor = v.strip().strip('"').strip("'")
        dest = mapa.get(chave)
        if dest and valor:
            os.environ[dest] = valor
            if chave.startswith("ZAPI_OMNI_"):
                os.environ[chave] = valor
    if os.environ.get("AGRO_WA_ZAPI_CHANNEL"):
        os.environ.setdefault("AGRO_WA_ZAPI_URL", "https://api.omni.z-api.io")


def _ler_database_url(path: Path) -> str:
    if not path.is_file():
        return ""
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        if k.strip() == "DATABASE_URL":
            return v.strip().strip('"').strip("'")
    return ""


def main() -> None:
    base = Path(__file__).resolve().parent
    if base.drive.upper() != "E:":
        print("O teste so sobe no disco E:.")
        sys.exit(1)
    os.chdir(base)
    url = (
        os.environ.get("ZAP_TESTE_DATABASE_URL")
        or _ler_database_url(base / ".env.wa-servidor")
    ).strip()
    if not url:
        print("Falta o Postgres local deste PC. Nao inventei endereco.")
        sys.exit(1)
    host = (urlparse(url).hostname or "").lower()
    if host not in {"127.0.0.1", "localhost", "::1"}:
        print("O teste so usa o Postgres deste PC. Nao liguei em banco de fora.")
        sys.exit(1)
    parts = urlparse(url)
    if parts.path.lstrip("/") != "agro_wa":
        print("O teste exige o banco local agro_wa; nenhum outro banco foi usado.")
        sys.exit(1)
    if not re.fullmatch(r"zapteste_[a-z0-9_]+", TEST_SCHEMA):
        print("Schema de teste inv├ílido.")
        sys.exit(1)
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if key.lower() not in {"options", "search_path"}
    ]
    query.append(("options", f"-csearch_path={TEST_SCHEMA}"))
    url = urlunparse(parts._replace(query=urlencode(query)))
    media = base / "var" / "wa-teste-media"
    tmp = base / "var" / "tmp"
    media.mkdir(parents=True, exist_ok=True)
    tmp.mkdir(parents=True, exist_ok=True)
    os.environ["DATABASE_URL"] = url
    os.environ["DJANGO_CONN_MAX_AGE"] = "0"
    os.environ["AGRO_WA_TESTE"] = "1"
    os.environ["AGRO_WA_DJANGO_URL"] = "http://127.0.0.1:8011"
    os.environ["AGRO_WA_MEDIA_ROOT"] = str(media)
    os.environ["AGRO_WA_AUTH_DIR"] = str(base / "whatsapp_atendimento" / TEST_AUTH_DIR)
    os.environ["AGRO_MONGO_ERP_DESLIGADO"] = "true"
    os.environ["AGRO_PDV_VENDA_SEM_MONGO_ERP"] = "true"
    os.environ["ALLOWED_HOSTS_EXTRA"] = "127.0.0.1,localhost"
    os.environ["CSRF_TRUSTED_ORIGINS_EXTRA"] = "http://127.0.0.1:8011,http://localhost:8011"
    os.environ["PDV_ENTREGA_WHATSAPP"] = ""
    # Keep every data/API integration out of the ensayo process.
    for chave in (
        "AGRO_LOJA_DATABASE_URL",
        "AGRO_SNAPSHOT_FONTE_DATABASE_URL",
        "AGRO_CATALOGO_FONTE_DATABASE_URL",
        "AGRO_CATALOGO_DEST_DATABASE_URL",
        "VENDA_ERP_API_BASE_URL",
        "VENDA_ERP_API_TOKEN",
        "VENDA_ERP_API_USER",
        "AGRO_ERP_PORTAL_BASE_URL",
        "VENDA_ERP_MONGO_URL",
        "VENDA_ERP_MONGO_DB",
        "REDIS_URL",
        "AGRO_WA_PDV_URL",
        "AGRO_WA_TUNEL_FIXO_ORIGIN",
        "AGRO_WA_PUBLIC_ORIGIN",
        "AGRO_WA_PIN_HANDOFF_KEY",
        "TRANSFERENCIA_WHATSAPP",
        "AGRO_WA_WAPI_TOKEN",
        "AGRO_WA_WAPI_INSTANCE_ID",
        "AGRO_WA_WAPI_WEBHOOK_URL",
        "AGRO_WA_EVO_URL",
        "AGRO_WA_EVO_INSTANCE",
        "AGRO_WA_EVO_KEY",
        "AGRO_WA_EVO_NUMERO",
        "AGRO_WA_ZAPI_URL",
        "AGRO_WA_ZAPI_CHANNEL",
        "AGRO_WA_ZAPI_SECRET",
        "AGRO_WA_ZAPI_INSTANCE_TOKEN",
        "AGRO_WA_ZAPI_NUMERO",
        "ZAPI_OMNI_CHANNEL",
        "ZAPI_OMNI_SECRET",
        "ZAPI_OMNI_KEYS",
        "WHATSAPP_CALLMEBOT_PHONE",
        "WHATSAPP_CALLMEBOT_APIKEY",
        "WHATSAPP_CALLMEBOT_PHONE_2",
        "WHATSAPP_CALLMEBOT_APIKEY_2",
        "WHATSAPP_CALLMEBOT_PHONE_3",
        "WHATSAPP_CALLMEBOT_APIKEY_3",
        "MP_POINT_ACCESS_TOKEN",
        "MP_POINT_TERMINAL_ID",
        "MP_POINT_VILA_ACCESS_TOKEN",
        "MP_POINT_VILA_TERMINAL_ID",
        "AGRO_COSMOS_TOKEN",
        "EMAIL_HOST",
        "EMAIL_HOST_USER",
        "EMAIL_HOST_PASSWORD",
        "NFC_E_CERT_PATH",
        "NFC_E_CERT_PASSWORD",
        "NFC_E_CSC_TOKEN",
        "AGRO_WA_BRIDGE_TOKEN",
    ):
        os.environ[chave] = ""
    if os.environ.get("ZAP_TESTE_ZAPI") == "1":
        _aplicar_zapi_ensaio_local(base)
    os.environ["MP_POINT_ENABLED"] = "false"
    os.environ["MP_POINT_VILA_ENABLED"] = "false"
    os.environ["NFC_E_ENABLED"] = "false"
    os.environ["TEMP"] = str(tmp)
    os.environ["TMP"] = str(tmp)
    token_file = base / "var" / "zap-teste-bridge.token"
    if token_file.exists():
        token = token_file.read_text(encoding="ascii").strip()
        if len(token) < 40 or not re.fullmatch(r"[A-Za-z0-9_-]+", token):
            print("Token local de teste inv├ílido; n├úo iniciei o servidor.")
            sys.exit(1)
    else:
        token = secrets.token_urlsafe(48)
        token_file.write_text(token + "\n", encoding="ascii")
    os.environ["AGRO_WA_BRIDGE_TOKEN"] = token
    # Recebimento deste processo ├® a ponte local; W-API nunca fica habilitada.
    os.environ["AGRO_WA_WAPI_RECEBER"] = "0"
    command = sys.argv[1:] or ["runserver", "127.0.0.1:8011", "--noreload"]
    os.execv(
        sys.executable,
        [sys.executable, "manage.py", *command],
    )


if __name__ == "__main__":
    main()
