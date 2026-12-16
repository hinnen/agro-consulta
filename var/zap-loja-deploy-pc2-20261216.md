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

## Pix loja (Z-API)

- **Instância PC2:** middleware **não** `META_WHATSAPP` → **`send-button-pix` não usar**.  
- **Agora:** **2× `send-text`** no cliente (`@lid`). Painel: **2 saídas** do operador (intro + chave); sem `pix_copy` monolito; eco webhook «Celular» suprimido. Ponte **não** poll saída Z-API.

## Pós-deploy

- Ctrl+F5 no Zap PC/celular.  
- Teste: **Enviar chave Pix** → cliente recebe **2 textos** (instrução + chave); painel sem «não saiu» / pendente na ponte.

## Links

- Compare: https://github.com/hinnen/agro-consulta/compare/whatsapp...zap-loja-release-20261216?expand=1