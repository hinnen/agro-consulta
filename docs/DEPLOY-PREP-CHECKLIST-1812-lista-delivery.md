# Deploy PREP — 18/12 Lista do Delivery (Gestão)

Pacote **LISTA-DELIVERY-GESTAO**. Isolado em cima da loja. **Não** é merge do `teste`. Sem branch `deploy/` no GitHub.

| Item | Valor |
|------|--------|
| Alvo loja | **v27.26.244** |
| Corte | `c5870bff6c494b0d67fd2910d58b70d23b33922a` (gerado de novo no dry-run se a base continuar igual) |
| Base | `ec7e237f` (**v27.26.243** colar foto + cofrinhos) |
| Prep | `scripts/prep_lista_delivery_gestao_1812.sh` (só SHA local; **sem** `deploy/` no GitHub) |
| Cutover | `scripts/cutover_loja_checklist_1812_lista_delivery.sh` |
| Migrate | **não** |
| Fora | catálogo/frete 0164–0165 · Zap · resto do `teste` · `catalogo_delivery.js` |

## O que sobe

Botão **Lista do Delivery** no Cadastro produtos. Tela `/produtos/gestao/delivery/`: Ligar/Desligar, Configurar, Vincular tamanhos. Abrir cadastro = modal; Fechar volta à lista.

Não mexe em PDV, caixa, finalizar venda, NFC-e, Repasse.

## Conferir (sem senha)

```bash
bash scripts/cutover_loja_checklist_1812_lista_delivery.sh
```

Deve imprimir `DRY_OK` e o SHA do corte. Se `producao` não for mais `ec7e237f`, **pare e refaça**.

## Loja (próximo chat — só frase + senha na mesma mensagem)

Pausar vendas nos dois PDVs. Depois:

```bash
bash scripts/cutover_loja_checklist_1812_lista_delivery.sh --exec "manda pra loja" 99738595
```

Aguardar Render **Live**. Smoke leitura: `/healthz` · `/pdv/` badge **v27.26.244**. Ctrl+F5 Cadastro → Lista do Delivery. Não abrir Repasse nem lançar venda de teste.

## Volta

`docs/ROLLBACK-CHECKLIST-1812-lista-delivery.md`. Só frase+senha. Sem migrate para desfazer.
