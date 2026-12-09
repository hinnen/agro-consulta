import hashlib
import subprocess
import sys

sha = sys.argv[1] if len(sys.argv) > 1 else "29d7acb5"
path = "produtos/static/produtos/qr/aniversario-agro-mais.html"
b = subprocess.check_output(["git", "show", f"{sha}:{path}"])
print(hashlib.sha256(b).hexdigest())
print("len", len(b))
print("crlf", b.count(b"\r\n"), "lf_only", b.count(b"\n") - b.count(b"\r\n"))
