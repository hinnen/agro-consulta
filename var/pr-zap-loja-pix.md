## O que sobe na loja (com «pode mudar o Zap» + senha no deploy)

- **UI:** botão **Enviar chave Pix** e **Outras opções** (disabled), PC + celular (`_wa_skin`, templates).
- **Backend:** `POST /api/atendimento-whatsapp/recurso-acao/` com `acao=pix` → `enviar_pix_copy_atendente`.
- **Z-API ativa (`zapi_modo_servico`):** **2× `send-text`** (intro + chave); sem `send-button-pix` (instância não META); ponte não poll saída.
- **Ponte Baileys (se voltar a usar):** fila `pix_copy` → `payment_info` → `cta_copy` → fallback **2 textos**; logs `pix payment_info` / `Enviado ok`.
- **API estável:** `login_required_zap_api` (401 JSON em vez de redirect HTML), CSRF no template + `postRecurso` com token/PIN na sessão.
- **Correções gerais:** `fetchJson` com `credentials: same-origin`, toast em `precisa_login`; PIN no `sessionStorage` para POSTs Zap.

## O que **não** sobe / só ativa em ensaio

| Item | Gate |
|------|------|
| Banner amarelo «Ensaio PC Renan» | `zap_ensaio_pc` / `AGRO_WA_TESTE` / `:8011` |
| PIX em 2 textos na ponte | `AGRO_WA_ALVO=local` ou `AGRO_WA_PIX_SO_TEXTO=1` |
| PIN 8h no ensaio | `AGRO_WA_TESTE=1` em `pdv_transf_loja_util` |
| `run_zap_teste.py`, `iniciar-zap-teste.bat` | **fora** deste branch |
| Manifest «Zap Teste» / start_url 8011 | **fora** (manifest loja inalterado) |
| Schema `zapteste_renan_*`, URLs DB vazias | **fora** |

## Deploy na loja (PC2)

1. Merge em `whatsapp` → pull no PC2.
2. **Reiniciar ponte** (`index.js` mudou) — uma janela só.
3. Django: reload habitual (sem mudar `.env` Z-API).
4. **Ctrl+F5** no Zap PC/celular.
5. **Validar botão Copiar Pix** com Z-API live no número da loja (não dá para simular 100% offline).

## Testes

- `scripts/verify_wa_xfer_pix_orc_path.py` — 75/77 OK (falhas `bot_html_*` já existentes no template bot).
- `scripts/verify_zap_ensaio_enviar.py` — só ensaio local (não afeta runtime loja).

## Base

- **Base:** `491bca1d` (`whatsapp`)
- **Head:** `60b88009` (`zap-loja-pix-20261216`)