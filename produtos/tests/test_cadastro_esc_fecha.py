"""CAD-ESC-FECHA — ESC fecha overlays do cadastro (botão Fechar)."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JS = ROOT / "produtos/static/produtos/js/agro_esc_fecha_overlay.js"
UI = ROOT / "produtos/templates/produtos/_agro_consulta_ui.html"
CAD = ROOT / "produtos/templates/produtos/produtos_cadastro_erp.html"
MODAL = ROOT / "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"


def test_script_esc_existe_e_nao_liga_no_pdv():
    js = JS.read_text(encoding="utf-8")
    assert "keydown" in js
    assert "Escape" in js
    assert "fechar-modal-editar" in js
    assert "noPdv" in js
    assert "/pdv" in js
    assert "sspin-locked" in js


def test_ui_inclui_esc_global():
    ui = UI.read_text(encoding="utf-8")
    assert "agro_esc_fecha_overlay.js" in ui
    assert "agro_pdv_overlay.js" in ui


def test_cadastro_usa_ui_compartilhada():
    cad = CAD.read_text(encoding="utf-8")
    assert '_agro_consulta_ui.html' in cad
    assert 'id="fechar-modal-editar"' in MODAL.read_text(encoding="utf-8")
    assert "function fecharModal()" in MODAL.read_text(encoding="utf-8")
