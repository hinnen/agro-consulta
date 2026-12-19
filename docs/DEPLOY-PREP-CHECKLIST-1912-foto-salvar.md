# Deploy PREP — 19/12 foto não ficava salva

Pacote **FOTO-SALVAR-MANTER**. Isolado em cima da loja **v27.26.276**. **Não** é merge do `teste`. Sem branch `deploy/` no GitHub. Sem migrate.

| Item | Valor |
|------|--------|
| Loja agora | **v27.26.276** @ `24b3d170` |
| Alvo | **v27.26.277** |
| Corte isolado | `cf8b7002` (pai `24b3d170`; gerado pelo prep, sem push) |
| Origem teste | `21defe7a` (ACT-90) |
| Prep | `scripts/prep_foto_salvar_manter_1912.sh` |
| Cutover | `scripts/cutover_loja_checklist_1912_foto_salvar.sh` |
| Migrate | **NÃO** |
| Fora | Zap horário/ponte · RT-SN · NCM em massa · resto do `teste` |

## O que sobe (fala de loja)

Foto colada no **Cadastro** (Salvar no Agro) ou na **Entrada de notas** **não some** depois.

1. Primeira foto do produto passa a gravar de verdade (antes o sistema tratava como «manter vazio»).
2. Se cola a foto na nota e em seguida salva o cadastro (ou o bip/código da nota grava o produto), a foto **fica**.
3. Dois PCs: o salvar que não pediu trocar foto **não apaga** a que o outro acabou de colar.

Não mexe em caixa, finalizar venda, NFC-e, Repasse, estoque. Sem tabela nova.

## Conferir (sem senha)

```bash
bash scripts/cutover_loja_checklist_1912_foto_salvar.sh
```

Deve imprimir `DRY_OK`. Se `producao` não for mais `24b3d170`, **pare e refaça**.

## Loja

Ainda **não**. Só frase + senha na mesma mensagem. Na senha: o script com `--exec` (ou o assistente). Depois **Ctrl+F5**. Cadastro → foto → Salvar no Agro. Entrada de NF → foto na linha → salvar o produto.

## Volta

`docs/ROLLBACK-CHECKLIST-1912-foto-salvar.md`. Só frase+senha. Sem migrate para desfazer.
