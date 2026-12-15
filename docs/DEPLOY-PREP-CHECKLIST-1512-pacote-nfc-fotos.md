# PREP — PACOTE loja 15/12 (NFC + fotos Gestão)

**Status:** pronto para produção (passo 2). **Não** sobe a loja sem senha.

## O que entra

| Item | Efeito na loja |
| ---- | -------------- |
| NFC automático em dinheiro | Código pronto; **`NFC_E_AUTO_DINHEIRO=false`** no Render (padrão) — cupom em dinheiro **não** vira automático |
| Emitir NFC-e na lista de vendas | Botão para cupom interno sem NF-e 55 na grade |
| Fotos em lote (Gestão) | PIN Gestão no painel; categorias no cadastro |

**Sem migrate.** **Fora:** catálogo online, frete 0165, fiscal PDF em massa, Zap, resto do `teste`.

## Base e corte

| Campo | Valor |
| ----- | ----- |
| Loja hoje | `producao` @ **`6c9bc7c3`** · v **27.26.184** |
| Corte PREP | **`c61e4f3b`** · v **27.26.196** |
| Kit | `scripts/prep_patch_checklist_1512_pacote_nfc_fotos.patch` |

## Conferência (já rodar no PREP)

```bash
./scripts/prep_checkpoint_checklist_1512_pacote_nfc_fotos.sh
```

Saída esperada: `PREP_CHECKPOINT_OK` + `DRY_OK`.

## Deploy loja (passo 3 — próximo chat)

1. **Pausar vendas** nas lojas (Renan).
2. Na máquina com clone e push:

```bash
git fetch origin producao teste
./scripts/cutover_loja_checklist_1512_pacote_nfc_fotos.sh --exec 'manda o pacote NFC e fotos pra loja' 99738595
```

3. Aguardar Render **Live** (sem migrate neste pacote).
4. Shell Render ou PC com `.env` produção:

```bash
bash scripts/post_deploy_checklist_1512_pacote_nfc_fotos.sh
```

5. **Smoke loja:** Ctrl+F5 · PDV · lista Vendas · cadastro fotos lote (PIN Gestão).
6. Conferir Render: **`NFC_E_AUTO_DINHEIRO`** ausente ou `false`.

## Volta

`docs/ROLLBACK-CHECKLIST-1512-pacote-nfc-fotos.md` — retorna para **v27.26.184** @ `6c9bc7c3`.