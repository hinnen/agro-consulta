# PREP — DELIVERY-EMB-BUSCA (v27.26.122)

Busca **Outros tamanhos neste card** (aba Delivery do cadastro) usa o motor do PDV: nome por palavras + código GM.

| Campo | Valor |
| ----- | ----- |
| **Base loja** | **v27.26.120** @ `7f24d5b3` |
| **Alvo** | **v27.26.122** |
| **Commit pronto** | ver `scripts/prep_ready_0112c_delivery_emb_busca.sha` · tag `prep-0112c-delivery-emb-busca-v2726122` |
| **Migrate** | **NÃO** |
| **Não mexe** | PDV · caixa · venda · vitrine (só a busca do vínculo) |

## Pré-voo

```bash
./scripts/preflight_loja_checklist_0112c_delivery_emb_busca.sh
```

## Na senha (vendas pausadas)

```bash
AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='99738595' \
  ./scripts/cutover_loja_checklist_0112c_delivery_emb_busca.sh --exec
```

**Obs.:** se o pacote **SISTAPP-PEDIDO-UX** (v27.26.123) subir antes, a ponta da loja muda — remontar este corte em cima da nova ponta antes do `--exec`.

## Depois

Ctrl+F5 · cadastro → aba Delivery → Outros tamanhos · digitar nome ou GM.
