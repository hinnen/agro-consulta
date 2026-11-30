# Corte 30/11c — catálogo (HOME-ORDEM + AUDITORIA + FOTO-A11Y)

**Status:** ✅ **no ar / Live** **v27.26.119** @ `4fc4e8c6` · Render `dep-dc6rnq942hec73dpe1v0`  
**Base antes:** **v27.26.116** @ `00d27d31` (CATALOGO-VITRINE)  
**Migrate:** **SIM** `produtos.0160` (`home_primeiro`) no build  
**Não** foi merge do `teste`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **CATALOGO-HOME-ORDEM** | Home: categorias em cima por padrão; Gestão escolhe destaques/mais pedidos em cima | **SIM** `0160` |
| 2 | **CATALOGO-AUDITORIA** | Carrinho que reabre; saldo Centro/Vila; busca do tamanho; telefone não vaza; CSS sem CDN | Não |
| 3 | **CATALOGO-FOTO-A11Y** | Miniatura no card; Escape fecha painéis; foto leve | Não |

**Não entra neste corte:** resto do `teste`; Zap/Evolution (só doc).  
**Limpeza 30/11:** `CATALOGO-VITRINE-PC` **não** é pendência — foi **absorvido** pela **CATALOGO-VITRINE** já no ar (**v27.26.116**).

**Não mexe:** PDV, caixa, venda, fiado, nota.

**Prova (o que deu neste prep):**
- `verify_catalogo_home_ordem_path.py` → VERIFY_OK  
- `verify_catalogo_auditoria_path.py` → VERIFY_OK (inclui testes Django do pacote)  
- `verify_catalogo_checklist_3011c_path.py` → dry-run do corte  
- Loja aberta: **não** retestado no celular da loja neste passo  

**Arquivos do corte:**
- Patch: `scripts/prep_patch_checklist_3011c_catalogo.patch` (cirúrgico — `models.py` só ganha `home_primeiro`; classes da loja ficam)
- Cutover: `scripts/cutover_loja_checklist_3011c_catalogo.sh`
- Pós: `scripts/post_deploy_checklist_3011c_catalogo.sh`
- Volta: `docs/ROLLBACK-CHECKLIST-3011c.md`

**Enviado:** `--exec` com frase + senha · `producao` @ `4fc4e8c6` · Render Live.

**Smoke:** healthz 200 · `/catalogo/` sem CDN · api vitrine 24 · Ctrl+F5 no celular.

**Volta:** `git push origin 00d27d31:producao` · ver rollback.
