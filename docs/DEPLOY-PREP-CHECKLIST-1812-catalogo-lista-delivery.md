# Deploy PREP — 18/12 Lista Delivery + catálogo (passo 2)

Pacote isolado em cima da loja. **Não** é merge do `teste`. Sem branch `deploy/` no GitHub. **Sem push `producao` neste chat.**

| Item | Valor |
|------|--------|
| Alvo loja | **v27.26.244** |
| Corte | `0c3ad9a567dd8f79ebbee0d2137470103dbc5ad3` (regenera no dry-run se a base continuar igual) |
| Base | `ec7e237f` (**v27.26.243** colar foto + cofrinhos) |
| Prep | `scripts/prep_catalogo_lista_delivery_1812.sh` |
| Cutover | `scripts/cutover_loja_checklist_1812_lista_delivery.sh` |
| Migrate | **SIM** `produtos.0164_catalogo_operacao` (depende de **0170**) + `produtos.0165_catalogo_frete_bairro` |
| Fora | Zap horário/ponte `bridge/arquivo` · RT-SN · NCM em massa · fotos lote extra · resto do `teste` |

## O que sobe

1. **Lista do Delivery** no Cadastro produtos (`/produtos/gestao/delivery/`).
2. **Frete por bairro + Pedidos online** no PDV (Assumir / Retomar). Campos `fretes_bairro` e `frete_catalogo`.
3. **Rodinha de GPS** no checkout do catálogo.
4. **WhatsApp no comprovante** + entrega só em **Jacupiranga** (bairros Agro).
5. **Operação comercial**: reenvio seguro, limites, cobertura, indicadores. Três tabelas (`CatalogoEnvioPedido`, `CatalogoLimiteRequisicao`, `CatalogoVisitaDia`) + `cobertura_entrega`.

Não mexe em caixa, NFC-e, Repasse, Zap da loja (atendimento).

## Migrates

No build da loja: **0164** (três tabelas + cobertura) depois **0165** (frete JSON + campo no pedido). **0164** neste corte aponta para **0170** (folha da loja). Não leva `0168` nem o grafo 0165×0167 do `teste`.

Cobertura e tarifas começam **vazias**: todos os bairros cadastrados atendidos; frete **a combinar** até a Gestão preencher.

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

Aguardar Render **Live**. Smoke: `/healthz` · PDV badge **v27.26.244**. Ctrl+F5: Cadastro → Lista do Delivery; Catálogo → Gestão (frete/cobertura); PDV **Pedidos online**. Não abrir Repasse nem lançar venda de teste neste smoke.

## Volta

`docs/ROLLBACK-CHECKLIST-1812-catalogo-lista-delivery.md`. Só frase+senha.
