# Deploy PREP — 18/12 Entrada NF foto overlay + Editar produto

Pacote **NF-FOTO-EDITAR-OVERLAY**. Isolado em cima da loja. **Não** é merge do `teste`. Sem branch `deploy/` no GitHub. Sem migrate.

| Item | Valor |
|------|--------|
| Alvo loja | **v27.26.276** |
| Corte (dry-run) | `24b3d170` (gerado de novo no dry-run se a base continuar igual) |
| Base | `c0554758` (**v27.26.274** foto lista + grade + ESC) |
| Origem teste | `3288abe9` (ACT-89) |
| Prep | `scripts/prep_nf_foto_editar_overlay_1812.sh` (só SHA local) |
| Cutover | `scripts/cutover_loja_checklist_1812_nf_foto_editar.sh` |
| Migrate | **NÃO** |
| Fora | Zap horário/ponte · RT-SN · NCM em massa · resto do `teste` |

## O que sobe (fala de loja)

Na **Entrada de notas**, etapa de produtos:

1. Clique na **foto** da linha: janela para arquivo ou Ctrl+V. Grava a foto no cadastro. Sem foto = logo da loja.
2. Clique no **nome**: abre **Editar produto** (as mesmas abas do Cadastro) por cima da nota. Faixa laranja **← Voltar para a nota**. Não abre mais a tela antiga de detalhe.

Não mexe em caixa, finalizar venda, NFC-e, Repasse, estoque.

## Conferir (sem senha)

```bash
bash scripts/cutover_loja_checklist_1812_nf_foto_editar.sh
```

Deve imprimir `DRY_OK`. Se `producao` não for mais `c0554758`, **pare e refaça**.

## Loja (próximo chat — só frase + senha na mesma mensagem)

Pausar vendas nos dois PDVs. Depois:

```bash
bash scripts/cutover_loja_checklist_1812_nf_foto_editar.sh --exec "manda pra loja" 99738595
```

Aguardar Render **Live**. Smoke leitura: `/healthz` · `/pdv/` badge **v27.26.276**. Ctrl+F5 → Entrada de NF → etapa produtos: foto e nome.

## Volta

`docs/ROLLBACK-CHECKLIST-1812-nf-foto-editar.md`. Só frase+senha. Sem migrate para desfazer.
