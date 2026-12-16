# Deploy Zap loja — PC2 (2026-12-16)

**Branch:** `zap-loja-release-20261216` → merge em `whatsapp`  
**Baseline PC2:** `491bca1d`  
**Sem senha Zap:** não executar na loja.

## Ordem (downtime ~4–6 min)

1. **Ponte off** — fechar a única janela Node (`iniciar.bat` / ponte WhatsApp). ~30 s  
2. **Git pull** — `C:\AgroWhatsApp\repo`: `git fetch origin` → `git checkout whatsapp` → `git pull` (ou merge `zap-loja-release-20261216`). ~1–2 min  
3. **Django restart** — serviço/processo porta **8000**. ~1 min  
4. **Ponte on** — subir **uma** ponte. ~30 s + Z-API ~1–2 min  

**Arquivos críticos:** `produtos/atendimento_whatsapp_util.py` (Pix Z-API), JS/templates Zap, `whatsapp_atendimento/index.js` (reinício ponte obrigatório).

## Pix loja (fix Z-API)

- **Antes:** `send-text` (intro) + `send-button-pix` falhava + `pix_copy` ia para Baileys (2ª bolha, 428).  
- **Agora:** só **`send-button-pix`** via fila Z-API (`@lid`); ponte **não** recebe saída com Z-API ativa.

## Pós-deploy

- Ctrl+F5 no Zap PC/celular.  
- Teste: **Enviar chave Pix** → cliente vê botão **Copiar** (1 mensagem no painel, sem pendente na ponte).

## Links

- Compare: https://github.com/hinnen/agro-consulta/compare/whatsapp...zap-loja-release-20261216?expand=1