#!/usr/bin/env python3
"""Prova — recusa barra no GM, GM repetido, barra já usada; PDV não vende órfão."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

OK = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global OK, FAIL
    if cond:
        OK += 1
        print(f"  OK  {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  FAIL {name}" + (f" — {detail}" if detail else ""))


def read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_contracts() -> None:
    print("== Contratos ==")
    util = read("produtos/cadastro_codigos_unicos_util.py")
    cat = read("produtos/catalogo_agro.py")
    views = read("produtos/views.py")
    busca = read("produtos/cadastro_busca_codigo_util.py")
    pdv = read("produtos/pdv_cadastro_rapido_util.py")
    check("util_ean", "def eh_barra_ean_no_campo_gm" in util)
    check("util_novo", "def erro_codigos_cadastro_novo" in util)
    check("util_remap", "def remapear_pids_overlay_orfao_se_existe_cadastro_real" in util)
    check("criar_pg", "erro_codigos_cadastro_novo" in cat)
    check("nao_copia_barra_gm", "codigo_nfe_salvar = (cod_nfe or cod_int or novo_id)" in cat)
    check("overlay_save", "erro_codigos_cadastro_editar" in views)
    check("mongo_criar", views.count("erro_codigos_cadastro_novo") >= 1)
    check("busca_remap", "remapear_pids_overlay_orfao_se_existe_cadastro_real" in busca)
    check("pdv_rapido", "pids_cadastro_real_por_barra" in pdv)
    check("pdv_orfao_skip", "pids_cadastro_real_por_barra" in views)
    check("tests_file", (ROOT / "produtos/tests_cadastro_codigos_unicos.py").is_file())


def _tabelas_minimas() -> None:
    import django
    from django.db.backends.signals import connection_created

    def _fk_off(sender, connection, **kwargs):
        if connection.vendor == "sqlite":
            connection.cursor().execute("PRAGMA foreign_keys=OFF")

    connection_created.connect(_fk_off)
    django.setup()
    from django.db import connection

    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    with connection.cursor() as cur:
        cur.execute("PRAGMA foreign_keys=OFF")
    with connection.schema_editor() as se:
        se.create_model(Produto)
        se.create_model(ProdutoGestaoOverlayAgro)
    with connection.cursor() as cur:
        cur.execute("PRAGMA foreign_keys=OFF")


def test_runtime() -> None:
    print("== Runtime SQLite ==")
    _tabelas_minimas()
    from produtos.cadastro_codigos_unicos_util import (
        eh_barra_ean_no_campo_gm,
        erro_codigos_cadastro_editar,
        erro_codigos_cadastro_novo,
        pids_cadastro_real_por_barra,
        remapear_pids_overlay_orfao_se_existe_cadastro_real,
    )
    from produtos.catalogo_agro import try_criar_produto_postgres_somente_agro
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    check("ean_sim", eh_barra_ean_no_campo_gm("9503360319054"))
    check("ean_gm_nao", not eh_barra_ean_no_campo_gm("GM9503"))
    err = erro_codigos_cadastro_novo(codigo_nfe="7894091370196", codigo_barras="")
    check("recusa_ean_gm", err is not None and "GM" in err)

    Produto.objects.create(
        produto_externo_id="pid-certo",
        nome="Shampoo certo",
        codigo_nfe="GM9503",
        codigo_interno="9503",
        codigo_barras="4567895672349",
        ativo=True,
    )
    ProdutoGestaoOverlayAgro.objects.create(
        produto_externo_id="pid-certo",
        codigo_nfe="GM9503",
        codigo_barras="4567895672349",
        cadastro_extras={"codigos_barras_opcionais": ["9503360319054"]},
    )
    ProdutoGestaoOverlayAgro.objects.create(
        produto_externo_id="AGRO545ORFAO",
        nome="Fantasma",
        codigo_nfe="9503360319054",
        codigo_barras="9503360319054",
    )
    check("gm_dup_novo", erro_codigos_cadastro_novo(codigo_nfe="GM9503") is not None)
    check(
        "barra_dup_novo",
        erro_codigos_cadastro_novo(codigo_nfe="GM9999", codigo_barras="4567895672349")
        is not None,
    )
    check(
        "legado_gm_dup_editar",
        erro_codigos_cadastro_editar(
            codigo_nfe="GM9503",
            produto_externo_id="pid-certo",
            codigo_nfe_no_payload=True,
            codigo_barras_no_payload=False,
        )
        is None,
    )
    reais = pids_cadastro_real_por_barra("9503360319054")
    check("real_por_extra", reais == ["pid-certo"], str(reais))
    rem = remapear_pids_overlay_orfao_se_existe_cadastro_real(
        ["AGRO545ORFAO", "pid-certo"], "9503360319054"
    )
    check("pdv_sem_orfao", rem == ["pid-certo"], str(rem))

    err_c, novo = try_criar_produto_postgres_somente_agro(
        {
            "nome": "Barra no GM",
            "codigo": "4252",
            "codigo_nfe": "7894091370196",
            "codigo_barras": "",
            "preco_venda": "1.00",
            "preco_custo": "1.00",
        }
    )
    check("criar_pg_recusa", err_c is not None and novo is None)
    check("criar_pg_nao_gravou", not Produto.objects.filter(codigo_interno="4252").exists())


def main() -> int:
    print("verify_cadastro_codigos_unicos_path")
    test_contracts()
    test_runtime()
    print(f"VERIFY_{'OK' if FAIL == 0 else 'FAIL'} {OK}/{OK + FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
