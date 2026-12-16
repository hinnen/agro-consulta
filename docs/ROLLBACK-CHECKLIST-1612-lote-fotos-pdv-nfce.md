# Rollback — lote 16/12 · FOTOS-AUTH2 + PDV-HIST + NFC-e vale

**Volta rápida (senha na mesma mensagem):**

```bash
git push origin 9cd033bf68de467040e68854a35bf34439af6475:producao
```

**Antes:** `producao` @ **`9cd033bf`** · VERSION **27.26.205** (FOTOS-LOTE-GESTAO-AUTH).

**Depois do corte:** `producao` @ **`0c5b140c`** · VERSION **27.26.208**.

**Migrate:** nenhuma.

**O que some ao voltar:** sync servidor do modal Fotos em lote; histórico aba 10 com operador do PIN no PDV edição rápida; bloqueio de Emitir/Reemitir NFC-e em venda de vale crédito.