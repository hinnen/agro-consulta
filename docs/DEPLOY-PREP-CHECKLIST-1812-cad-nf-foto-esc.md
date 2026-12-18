# Deploy PREP — 18/12 foto cadastro + grade NF + ESC (passo 2)

Pacote isolado. **✅ Live v27.26.274** @ `c0554758` · Render `dep-dcipgf0n74is73dllbog` **17:32 (São Paulo)**. **Não** é merge do `teste`. Sem migrate.

| Item | Valor |
|------|--------|
| Alvo loja | **v27.26.274** |
| Base | `0c3ad9a5` (**v27.26.244** catálogo + Lista Delivery) |
| Prep | `scripts/prep_cad_nf_foto_esc_1812.sh` |
| Cutover | `scripts/cutover_loja_checklist_1812_cad_nf_foto_esc.sh` |
| Migrate | **NÃO** |
| Fora | Zap horário/ponte · RT-SN · NCM em massa · resto do `teste` |

## O que sobe (fala de loja)

1. **Cadastro:** coluna **Foto** à esquerda do nome; menu **Colunas** liga/desliga Foto; linha mais alta; sem foto mostra o **logo da loja** (só na lista, não grava no produto). Miniatura pequena (`w=64`, lazy).
2. **Entrada de notas:** grade mais larga; foto na linha; **CÓD. GM** numa linha; foto e descrição **não se sobrepõem**; sem foto = logo.
3. **ESC** no Cadastro fecha o overlay de cima (Editar produto = Fechar). **Não** no PDV.

Não mexe em caixa, finalizar venda, NFC-e, Repasse, estoque.

## Conferir (sem senha)

```bash
bash scripts/cutover_loja_checklist_1812_cad_nf_foto_esc.sh
```

Deve imprimir `DRY_OK`. Se `producao` não for mais `0c3ad9a5`, **pare e refaça**.

## Loja (próximo pedido — só frase + senha na mesma mensagem)

Pausar vendas. Depois:

```bash
bash scripts/cutover_loja_checklist_1812_cad_nf_foto_esc.sh --exec "manda pra loja" 99738595
```

Ctrl+F5: Cadastro (foto + ESC) · Entrada de NF (foto + CÓD.).

Volta: `docs/ROLLBACK-CHECKLIST-1812-cad-nf-foto-esc.md` → `0c3ad9a5`.
