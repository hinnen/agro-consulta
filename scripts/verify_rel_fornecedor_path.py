# -*- coding: utf-8 -*-
"""
REL-FORNECEDOR — prova do path num sqlite novo, só com as tabelas do relatório.

Não usa o sqlite da LAN (schema velho, sem a coluna de unidade do item).

1) Ranking que já existe (/relatorios/mais-vendidos/): filtro fornecedor, um ou vários.
2) Tela nova (/relatorios/vendas-fornecedor/): somada por fornecedor.

  python scripts/verify_rel_fornecedor_path.py
"""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
sys.path.insert(0, str(ROOT))

import django

django.setup()

from django.contrib.sessions.models import Session
from django.db import connections

from produtos.models import ItemVendaAgro, Produto, ProdutoGestaoOverlayAgro, VendaAgro
from produtos.tests_rel_fornecedor_path import (
    RelFornecedorContratoTests,
    RelFornecedorPathTests,
)


def _banco_de_prova() -> str:
    """Sqlite vazio com o schema atual. O arquivo da LAN fica de fora."""
    nome = tempfile.mktemp(suffix="-rel-fornecedor.sqlite3")
    conn = connections["default"]
    conn.close()
    conn.settings_dict["NAME"] = nome
    conn.close()
    with conn.schema_editor() as editor:
        for model in (
            Produto,
            ProdutoGestaoOverlayAgro,
            VendaAgro,
            ItemVendaAgro,
            Session,
        ):
            editor.create_model(model)
    return nome


def _rodar(cls, nomes: list[str]) -> list[str]:
    falhas: list[str] = []
    for nome in nomes:
        teste = cls(nome)
        try:
            teste.setUp()
            getattr(teste, nome)()
            print("OK", nome)
        except Exception as exc:
            falhas.append(f"{nome}: {exc}")
            print("FAIL", nome, exc)
        finally:
            try:
                teste.tearDown()
            except Exception:
                pass
    return falhas


def main() -> int:
    banco = _banco_de_prova()
    print("banco de prova", banco)
    falhas: list[str] = []
    conn = connections["default"]
    conn.disable_constraint_checking()
    try:
        RelFornecedorPathTests.setUpTestData()
        falhas += _rodar(
            RelFornecedorPathTests,
            [
                "test_overlay_e_ranking",
                "test_tela_nova_e_grupo_antigo",
                "test_http_ranking_tela_nova_e_excel",
            ],
        )
        falhas += _rodar(
            RelFornecedorContratoTests,
            ["test_parse_e_limpar", "test_rotas_e_pdv"],
        )
    finally:
        connections["default"].close()
        try:
            os.remove(banco)
        except OSError:
            pass
    print("--- VERIFY_OK ---" if not falhas else "--- VERIFY_FAIL ---")
    for item in falhas:
        print(" -", item)
    return 1 if falhas else 0


if __name__ == "__main__":
    raise SystemExit(main())
