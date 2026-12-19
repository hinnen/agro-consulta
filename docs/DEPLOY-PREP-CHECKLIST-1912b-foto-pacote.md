# Deploy PREP — 19/12b pacote foto

Pacote único sobre a loja **v27.26.276**. **Não** é merge do `teste`. Sem branch `deploy/` no GitHub. Sem migrate.

Substitui o PREP isolado **v27.26.277** (só «foto não some»): aquele corte ficou velho.

| Item | Valor |
|------|--------|
| Loja agora | **v27.26.276** @ `24b3d170` |
| Alvo | **v27.26.281** |
| Origem teste | `20b84554` |
| Prep | `scripts/prep_foto_pacote_1912b.sh` |
| Cutover | `scripts/cutover_loja_checklist_1912b_foto_pacote.sh` |
| Migrate | **NÃO** |
| Fora | Zap horário/ponte · RT-SN · NCM em massa · resto do `teste` |

## O que sobe (fala de loja)

1. **Foto não some** ao salvar no Cadastro ou na Entrada de NF. Primeira foto grava.
2. **Foto nova** vira quadrado sem cortar (saco vertical preenche a altura; faixa branca só nas laterais).
3. **PDV slim** passa a mostrar a foto do cadastro.
4. **Lista do Cadastro:** miniatura maior, foto inteira.
5. **Foto já no sistema:** a tela deixa de cortar; o arquivo antigo **não é regravado**. No Editar, a prévia usa a mesma leitura (não o recorte cru).

Não mexe em caixa, finalizar venda, NFC-e, Repasse, estoque. Sem tabela nova.

## Conferir (sem senha)

```bash
bash scripts/cutover_loja_checklist_1912b_foto_pacote.sh
```

Deve imprimir `DRY_OK`. Reforço 19/12 **13:42 São Paulo**: `DRY_OK`, candidato `84577002`, `origin/producao` ainda `24b3d170`. Se `producao` não for mais `24b3d170`, **pare e refaça**. Sem `--exec` neste passo.

## Loja

✅ **Live v27.26.281** @ `84577002` · Render `dep-dcjb860ae00c73a9rld0` **13:43 (São Paulo)** · `/healthz` 200 · PDV **v27.26.281**. Depois **Ctrl+F5**.

## Volta

`docs/ROLLBACK-CHECKLIST-1912b-foto-pacote.md`. Só frase+senha. Sem migrate para desfazer.
