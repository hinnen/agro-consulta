# Deploy — prova e loja

Padrão atual. Texto antigo de staging/PR **não** manda.

## Prova

- Validar no **PC local**: Chrome em `http://127.0.0.1:8000` (`docs/TESTE-LOCAL.md`).
- Branch Git `teste`: commit + push ao fechar entrega (backup).
- Render de teste / staging **não** é gate e **não** libera a loja.

## Loja

- Branch `producao` → Render da loja (SistVale).
- Só com **frase explícita + senha** na **mesma** mensagem do Renan.
- Preparar corte **não** é loja.
- Ignorar `main` / `principal`.
- Não inventar outro caminho de deploy.

## Os três passos

1. Entrega fechada → **só no teste**.
2. Renan pede preparar → **pronto**. Loja ainda não muda.
3. Frase + senha → **no ar**.

Detalhe: `AGENTS.md`, `CARTAO.md`, topo do `banana.md`.
