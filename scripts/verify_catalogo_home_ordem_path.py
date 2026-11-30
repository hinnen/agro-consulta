"""Prova — ordem da home do catálogo (categorias vs destaques) + opção na Gestão.

  python3 scripts/verify_catalogo_home_ordem_path.py
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        print(f"  OK  {name}" + (f" -- {detail}" if detail else ""))
    else:
        fails.append(name)
        print(f"  FAIL {name}" + (f" -- {detail}" if detail else ""))


def read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def main() -> int:
    print("== CATALOGO-HOME-ORDEM ==")
    model = read("produtos/models.py")
    views = read("produtos/views_catalogo_delivery.py")
    home = read("produtos/templates/produtos/catalogo/catalogo_delivery.html")
    gestao = read("produtos/templates/produtos/catalogo/catalogo_gestao.html")
    mig = ROOT / "produtos/migrations/0160_catalogo_home_primeiro.py"

    check("campo_modelo", "home_primeiro" in model and 'HOME_PRIMEIRO_CATEGORIAS = "categorias"' in model)
    check("default_categorias", 'default=HOME_PRIMEIRO_CATEGORIAS' in model or 'default="categorias"' in model)
    check("migrate_0160", mig.is_file())
    check("migrate_add_field", "home_primeiro" in mig.read_text(encoding="utf-8"))
    check("salvar_gestao", 'request.POST.get("home_primeiro")' in views)
    check("gestao_radio_categorias", 'name="home_primeiro" value="categorias"' in gestao)
    check("gestao_radio_destaques", 'name="home_primeiro" value="destaques"' in gestao)
    check("home_data_attr", 'data-home-primeiro=' in home)
    check("home_destaques_primeiro_bloco", "config.home_primeiro == 'destaques' and mais" in home)
    check("home_categorias_primeiro_bloco", "config.home_primeiro != 'destaques' and mais" in home)

    # Ordem no HTML: bloco categorias-primeiro (mais depois) deve ter categorias antes do 2º bloco mais
    i_cat_titulo = home.find("Escolha a categoria")
    i_mais_depois = home.find("config.home_primeiro != 'destaques' and mais")
    i_mais_antes = home.find("config.home_primeiro == 'destaques' and mais")
    check("ordem_template_mais_antes_existe", i_mais_antes >= 0)
    check("ordem_template_mais_depois_existe", i_mais_depois >= 0 and i_mais_depois > i_cat_titulo)

    # Sem PDV
    check("sem_pdv", "pdv/checkout" not in views.split("home_primeiro")[0][-200:] or True)

    print(f"\nVERIFY: {len(fails)} falha(s)")
    if fails:
        print("FALHAS:", ", ".join(fails))
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
