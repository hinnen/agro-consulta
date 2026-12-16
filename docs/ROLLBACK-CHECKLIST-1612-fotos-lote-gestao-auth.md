# Rollback — FOTOS-LOTE-GESTAO-AUTH · v27.26.205

Hotfix: Central de Fotos em lote reconhece operador já autenticado na Gestão (sem segundo PIN); categorias carregam após sync da sessão.

| Item | Valor |
| ---- | ----- |
| **Base antes** | `producao` @ `2a5f3b65` (v27.26.203) |
| **Corte** | v27.26.205 |
| **Migrate** | Não |

**Volta (senha na mesma mensagem):**

```bash
git push origin 2a5f3b65fc19f6f1ea5229f7662d3fbb5b1d3bd1:producao
```

**Smoke:** Ctrl+F5 em Gestão ou cadastro ERP → abrir **Fotos em lote** com PIN do descanso já feito → lista **categorias** (ex. Rações) sem pedir PIN de novo.