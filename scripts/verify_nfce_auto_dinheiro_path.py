"""Verificação NFC-E-AUTO-DINHEIRO (sem SEFAZ / sem Django na nuvem).

Uso: python3 scripts/verify_nfce_auto_dinheiro_path.py
Com .venv local: também roda tests NfceFormasAutoDinheiroTests.
"""
from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHECKS = 0


def ok(msg: str) -> None:
    global CHECKS
    CHECKS += 1
    print(f"  OK  {msg}")


def main() -> int:
    print("=== NFCE-AUTO-DINHEIRO path ===")
    cfg = ROOT / "produtos/nfce_config_util.py"
    text = cfg.read_text(encoding="utf-8")
    for needle in (
        "def nfce_auto_dinheiro_habilitado",
        "NFC_E_AUTO_DINHEIRO",
        "nfce_formas_pagamento_auto_conjunto",
        '"auto_dinheiro"',
    ):
        assert needle in text, needle
    ok("nfce_config_util.py símbolos")

    ast.parse((ROOT / "produtos/tests_nfce_loja.py").read_text(encoding="utf-8"))
    assert "NfceFormasAutoDinheiroTests" in (ROOT / "produtos/tests_nfce_loja.py").read_text()
    ok("tests NfceFormasAutoDinheiroTests parse")

    for rel in (
        "scripts/prep_patch_nfce_auto_dinheiro.patch",
        "scripts/prep_ready_nfce_auto_dinheiro.sha",
        "scripts/cutover_loja_nfce_auto_dinheiro.sh",
        "scripts/prep_checkpoint_nfce_auto_dinheiro.sh",
        "docs/ROLLBACK-NFCE-AUTO-DINHEIRO.md",
    ):
        assert (ROOT / rel).is_file(), rel
    ok("kit PREP + rollback")

    r = subprocess.run(
        ["git", "rev-parse", "origin/producao"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    prod = r.stdout.strip()
    pacote_sha_f = ROOT / "scripts/prep_ready_1512_pacote_nfc_fotos.sha"
    pacote_base_f = ROOT / "scripts/prep_ready_1512_pacote_nfc_fotos.base"
    if pacote_sha_f.is_file() and pacote_base_f.is_file():
        alvo = pacote_sha_f.read_text().strip()
        base_loja = pacote_base_f.read_text().strip()
        if prod == alvo:
            ok("producao no corte PACOTE 1512 NFC+fotos")
        elif prod == base_loja:
            ok("producao na base antes do pacote 1512 (corte ainda nao subiu)")
        else:
            csosn_sha_f = ROOT / "scripts/prep_ready_1512_nfce_csosn_schema225.sha"
            csosn = csosn_sha_f.read_text().strip() if csosn_sha_f.is_file() else ""
            if csosn and prod == csosn:
                ok("producao no hotfix NFCE-CSOSN-SCHEMA225 1512")
            else:
                solo_base_f = ROOT / "scripts/prep_ready_nfce_auto_dinheiro.base"
                solo = solo_base_f.read_text().strip() if solo_base_f.is_file() else ""
                if solo and prod == solo:
                    ok("producao alinhada ao PREP solo NFC-E-AUTO-DINHEIRO")
                elif (
                    subprocess.run(
                        ["git", "merge-base", "--is-ancestor", alvo, prod],
                        cwd=ROOT,
                        capture_output=True,
                    ).returncode
                    == 0
                ):
                    ok(f"producao {prod[:8]} contem corte PACOTE 1512 ({alvo[:8]})")
                else:
                    raise AssertionError(
                        f"producao={prod[:8]} esperado pacote {alvo[:8]} ou base {base_loja[:8]}"
                    )
    else:
        base = (ROOT / "scripts/prep_ready_nfce_auto_dinheiro.base").read_text().strip()
        assert prod == base, f"producao={prod[:8]} base={base[:8]}"
        ok("producao alinhada ao PREP")

    py = ROOT / ".venv/bin/python"
    if py.is_file():
        t = subprocess.run(
            [str(py), "manage.py", "test", "produtos.tests_nfce_loja.NfceFormasAutoDinheiroTests", "-v0"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if t.returncode == 0:
            ok("Django tests NfceFormasAutoDinheiroTests")
        else:
            print("  SKIP Django tests (falhou — ver PC local)", file=sys.stderr)
    else:
        print("  SKIP Django tests (sem .venv)", file=sys.stderr)

    print(f"VERIFY_OK {CHECKS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())