# Deploy loja — pacote unificado 16/12 · v27.26.230

Preparação (passo 2). **Ainda não é loja** até frase + senha (passo 3).

## O que sobe

1. **Fotos em lote** — busca igual Gestão, lista estilo PDV, família GM, PNG na conferência, categorias no modal (`fotos_lote.js?v=20`).
2. **Entrega antiga (#39)** — data escolhida vale para qualquer forma paga; aviso no fechar caixa; botões **RECEBIDO HOJE** / **RECEBIDO ONTEM**.
3. **Via do entregador (#44)** — aviso **PEGAR LOCALIZAÇÃO DO CLIENTE** na via/reimpressão quando não há Plus Code (`b24eaaf8` / `pdv_wizard.js` + painel Entregas).
4. **Cupom em Dinheiro automático** — código já existia no pacote NFC; na Render **manter `NFC_E_AUTO_DINHEIRO` desligado** até combinar com Renan.

**Não sobe:** catálogo/frete (0164–0165) · Zap · FISCAL-PDF massa · resto do `teste`.

## Antes do push (Renan na loja)

1. **Pausar vendas** nos dois PDVs (sem finalizar carrinho pela metade).
2. Avisar caixa: janela curta (~5–10 min) enquanto o Render faz o build.

## Cutover (assistente, passo 3)

```bash
git fetch origin producao teste
./scripts/prep_checkpoint_checklist_1612_pacote_unificado.sh
./scripts/cutover_loja_checklist_1612_pacote_unificado.sh --exec "pode subir para produção" 99738595
```

(Não fazer merge de `teste` → `producao`.)

## Render

1. Aguardar deploy **Live** e migrate no build.
2. **Migrate:** esperado **nenhuma migration nova** (0166+0167 já aplicadas). Se o log mostrar só «No migrations to apply», OK.
3. **Env:** não alterar `NFC_E_AUTO_DINHEIRO` (off). Não copiar `AGRO_FONTE_CATALOGO=agro_pg` do PC — só teste local.

## Smoke (Renan)

1. `https://www.sistvale.com.br/healthz` → ok.
2. Home ou `/consulta/` → badge **v27.26.230** (Ctrl+F5).
3. Cadastro → **Fotos em lote** → buscar nome/GM · vincular linha.
4. PDV → retomar entrega de dia anterior paga → **RECEBIDO ONTEM** → fechar venda → fechar caixa: aviso com data.
5. PDV / Entregas → via do entregador **sem** Plus Code → aviso amarelo; **com** Plus Code → sem aviso.
6. Retomar vendas nos PDVs.

**Rollback:** `docs/ROLLBACK-CHECKLIST-1612-pacote-unificado.md`