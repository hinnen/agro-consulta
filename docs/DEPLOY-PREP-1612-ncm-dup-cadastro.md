# Deploy loja — hotfix NCM cadastro duplicado · v27.26.231

Preparação (passo 2). **Ainda não é loja** até frase + senha (passo 3).

## O que sobe

1. **NCM comprovado no cadastro** — ao **Salvar** no modal ERP com NCM de 8 dígitos, grava `ncm_aprovado` + `ncm_comprovacao` e espelha `Produto.ncm` (cupom NFC-e usa `fiscal_por_produto_id`).
2. **Duplicar produto** — se o NCM copiado for igual ao do pai, herda a comprovação na tela (evita cupom sem NCM em produto novo).
3. **Escopo GM4420** — produtos já duplicados **antes** deste deploy (ex. **GM4420**, venda **#15190**): o código **não** reescreve overlay antigo sozinho. Depois do deploy, escolha **uma**:
   - **Recomendado:** Cadastro ERP → abrir **GM4420** → conferir NCM na aba fiscal → **Salvar** (dispara a sincronização).
   - **Opcional (SQL Render Shell):** só se souber o `produto_externo_id` e o NCM fiscal; exemplo genérico:

```sql
-- Substitua :pid e :ncm (8 dígitos). Confira antes com SELECT.
UPDATE produtos_produto SET ncm = ':ncm' WHERE produto_externo_id = ':pid';
UPDATE produtos_produtogestaooverlayagro
SET cadastro_extras = jsonb_set(
  jsonb_set(COALESCE(cadastro_extras, '{}'::jsonb), '{ncm_aprovado}', to_jsonb(':ncm'::text)),
  '{ncm_comprovacao}', 'true'::jsonb
)
WHERE produto_externo_id = ':pid';
```

**Cupom Dinheiro automático:** já **Live** no pacote **v27.26.230** (`NFC_E_AUTO_DINHEIRO=true`). Este corte **não** mexe na flag.

**Não sobe:** merge do `teste` · fotos lote extra · catálogo/frete · Zap · FISCAL-PDF massa.

## Antes do push (Renan)

1. **Pausar PDVs** (~2–5 min de build).
2. Avisar caixa: só correção de cadastro/cupom — PDV e caixa seguem iguais na lógica de venda.

## Cutover (assistente, passo 3)

```bash
git fetch origin producao
./scripts/prep_checkpoint_checklist_1612_ncm_dup_cadastro.sh
./scripts/cutover_loja_checklist_1612_ncm_dup_cadastro.sh --exec "pode subir hotfix NCM cadastro" 99738595
```

(Não fazer merge de `teste` → `producao`.)

## Render

1. Aguardar deploy **Live**.
2. **Migrate:** nenhuma nova.
3. **Env:** sem mudança.

## Smoke (Renan)

1. `/healthz` → ok · badge **v27.26.231** (Ctrl+F5).
2. Cadastro → produto **novo** ou duplicado → NCM 8 dígitos → **Salvar** → reemitir cupom teste (homologação se aplicável).
3. Se usar **GM4420:** abrir cadastro → **Salvar** → **Vendas** → reemitir cupom da venda **#15190** (ou a que falhou).
4. Retomar PDVs.

**Rollback:** `docs/ROLLBACK-CHECKLIST-1612-ncm-dup-cadastro.md`