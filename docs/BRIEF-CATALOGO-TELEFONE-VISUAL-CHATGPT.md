# Brief técnico — Catálogo delivery: telefone primeiro + vínculo cadastro + visual (V2 parte 3)

**Projeto:** `hinnen/agro-consulta` (SistVale / GM Agro)  
**Branch de trabalho:** `teste` (não usar `main`; não criar `cursor/*` nem `deploy/*` sem fluxo de corte)  
**Estado em 30/12/2026:** combinado com o Renan; **não implementado** após este brief. Loja (`producao`) já tem pedidos de catálogo funcionando; este pacote é evolução UX + dados.  
**Público-alvo deste arquivo:** ChatGPT / outro agente de UI — linguagem técnica.

---

## 1. Problema observado (produção)

- Pedido pelo catálogo **chegou no PDV** (Pedidos online) e o fluxo geral **funcionou**.
- Cliente de teste já existia: `ClienteAgro` **«Renan Hinnen 1403»** com WhatsApp cadastrado.
- No checkout do catálogo ele digitou nome **«Renan Hinnen»** e o **mesmo telefone**.
- No PDV o card apareceu como **«Renan Hinnen»** (nome digitado), sugerindo cadastro “novo” ou desvinculado do cadastro **1403**.

**Hipóteses no código (não cravadas sem SELECT na loja):**

1. Vínculo por telefone falhou (normalização rígida) e o sistema **criou** outro `ClienteAgro`.
2. Vínculo existiu, mas a **UI do PDV** mostra `PedidoEntrega.cliente_nome` (texto do catálogo), não `ClienteAgro.nome`.

Investigação local: `/cursor/stores/bc-bab63d70-daaf-43f9-aa0a-5822d1e50775/internal/catalogo-cliente-telefone-3012.md`.

---

## 2. Escopo combinado para implementação (duas frentes)

### 2.A — Dados e PDV (backend + PDV)

| Item | Comportamento desejado |
|------|------------------------|
| Busca de cliente | Antes de **criar** `ClienteAgro`, usar a mesma lógica flexível do Zap: `cliente_agro_por_whatsapp_flex` (`produtos/cliente_whatsapp_util.py`) — opcional `55`, 10 vs 11 dígitos (nono dígito celular). |
| Hoje no catálogo | `_vincular_cliente_catalogo` (`produtos/catalogo_delivery_util.py`) usa `cliente_agro_por_whatsapp` + tentativa literal `55` + digits; **não** usa a flex. |
| Um cadastro | Associar `PedidoEntrega.cliente` ao `ClienteAgro` encontrado; **não** alterar o nome do cadastro por causa do nome digitado. |
| Vários cadastros no mesmo número | Não “chutar”; política a definir no implementador (bloquear criação e pedir operador **ou** manter criação — hoje criaria duplicata). |
| Nome no PDV | Se `pedido.cliente_id` preenchido, cards em **Pedidos online** / retomar devem preferir **`cliente.nome`**, com fallback para `cliente_nome` digitado. Arquivos: `produtos/entrega_pdv_pendente_util.py` (`serializar_entrega_pendente_pdv`, `_estado_pdv_pedido_catalogo`), `produtos/static/produtos/js/pdv_wizard.js` (`htmlEntregaPendenteCard`). |
| Privacidade API pública | Endpoint `/catalogo/api/cliente/` **não** deve expor “telefone já cadastrado” ao visitante anônimo. Fluxo novo: após **Buscar**, o servidor pode devolver dados **para sessão/checkout** (autenticado por token de carrinho / sessão checkout), sem listar existência em GET público aberto. |

### 2.B — UX checkout (novo passo antes do formulário completo)

| Item | Comportamento desejado |
|------|------------------------|
| Ordem | **1)** Telefone + botão **Buscar** → **2)** Resto (nome, endereço, frete, pagamento) conforme hoje. |
| DDD padrão | **13** (região da loja), editável. |
| Código país **55** | Oculto / ignorado na UI (Brasil); persistência interna pode normalizar para dígitos sem obrigar `+55` na digitação. |
| Nono dígito **9** | **Não** pré-preencher fixo. Copy curta: “Se for celular, comece pelo 9.” |
| Buscar — achou 1 | Avançar; pré-preencher nome/endereço **se** política permitir; **não** mostrar mensagem do tipo “você já é cliente”. |
| Buscar — não achou | Avançar para cadastro completo (nome + endereço + …). |
| Buscar — erro / ambíguo | Mensagem genérica; sem vazar cadastro de terceiros. |

**Implementação provável:** novo modal ou etapa antes de `#modal-checkout` atual; JS em `produtos/static/produtos/js/catalogo_delivery.js`; template `produtos/templates/produtos/catalogo/catalogo_delivery.html`; novo endpoint POST (ex.: `/catalogo/api/checkout/buscar-telefone/`) em `produtos/views_catalogo_delivery.py`.

### 2.C — Visual catálogo V2 (parte 3 — já planejada, mesma retomada)

Itens pendentes registrados (ACT-107), **independentes** do telefone mas no mesmo sprint visual:

- Botão **Adicionar** no celular sem encostar na borda da tela.
- Unidade no carrinho sem “cartão” pesado (mais leve).
- Ficha **granel** e **foto real** do produto: conferir layout mobile.
- Paleta / escala: emerald–orange–slate; `max-width` ~28rem (`.shell`); Tailwind build em `produtos/static/produtos/css/catalogo_tailwind.css`.
- **Não** depender de CDN externo no catálogo público.

Referência de parecer anterior (outro pacote GM-Delivery): `docs/parecer-catalogo-delivery.md` (store espelho em Library do projeto).

---

## 3. HTML existente (produção / teste) — checkout atual

Arquivo: `produtos/templates/produtos/catalogo/catalogo_delivery.html`  
Modal atual (`#modal-checkout`) já contém telefone + nome no **mesmo** formulário:

```html
<!-- Trecho real (simplificado) — linhas ~471+ -->
<div id="modal-checkout" class="fixed inset-0 z-50 hidden ..." role="dialog">
  ...
  <input id="checkout-telefone" inputmode="tel" required placeholder="13999999999"
         class="w-full mt-1 p-3 border-2 border-slate-200 rounded-xl text-base"
         autocomplete="tel" enterkeyhint="next">
  <input id="checkout-nome" required
         class="w-full mt-1 p-3 border-2 border-slate-200 rounded-xl text-base"
         autocomplete="name">
  <!-- + endereço, frete, forma pagamento, etc. -->
</div>
```

JS: `produtos/static/produtos/js/catalogo_delivery.js` — abre checkout em `fecharCheckout` / `abrirDialogo(..., "checkout-telefone")`; persiste telefone em `localStorage` chave `catalogo_checkout_wa_v1`.

**Não há** HTML commitado ainda para o passo “só telefone + Buscar”. Abaixo: **wireframe sugerido** para o ChatGPT iterar visual (não é código de produção).

---

## 4. Wireframe HTML sugerido (rascunho UI — ChatGPT)

```html
<!-- modal-telefone-catalogo — NOVO, antes do modal-checkout -->
<div id="modal-telefone-catalogo" class="fixed inset-0 z-50 flex items-end justify-center bg-black/60 shell"
     role="dialog" aria-labelledby="tel-titulo">
  <div class="w-full max-w-md bg-white rounded-t-2xl p-4 pb-[calc(1rem+env(safe-area-inset-bottom))]">
    <h2 id="tel-titulo" class="text-lg font-bold text-slate-900">Seu WhatsApp para o pedido</h2>
    <p class="text-sm text-slate-600 mt-1">Usamos só para entrega e avisos. DDD da região já veio; confira o número.</p>

    <div class="flex gap-2 mt-4 items-stretch">
      <label class="flex-none w-16">
        <span class="text-xs font-semibold text-slate-500">DDD</span>
        <input id="tel-ddd" inputmode="numeric" maxlength="2" value="13"
               class="w-full mt-1 p-3 border-2 border-slate-200 rounded-xl text-center text-lg font-semibold" />
      </label>
      <label class="flex-1 min-w-0">
        <span class="text-xs font-semibold text-slate-500">Número (só dígitos)</span>
        <input id="tel-numero" inputmode="tel" autocomplete="tel-national" placeholder="9 8765 4321"
               class="w-full mt-1 p-3 border-2 border-slate-200 rounded-xl text-lg" />
      </label>
    </div>
    <p class="text-xs text-slate-500 mt-2">Celular: comece pelo 9. Fixo: não precisa do 9.</p>

    <button type="button" id="btn-buscar-telefone"
            class="w-full mt-4 py-3.5 rounded-xl bg-primary text-white font-bold text-base">
      Buscar
    </button>
    <p id="tel-erro" class="hidden text-sm text-red-600 mt-2" role="alert"></p>
  </div>
</div>
```

**Integração esperada (Cursor):** sucesso → preencher estado do checkout → abrir `#modal-checkout` com campos já setados ou somente leitura conforme regra; falha → mesmo checkout vazio.

---

## 5. Fluxo de pedido (referência código)

```
catalogo_delivery.js (checkout)
  → POST API criar pedido
produtos/views_catalogo_delivery.py
  → criar_pedido_catalogo_delivery()  [catalogo_delivery_util.py]
       → extrair_whatsapp_digits(telefone)
       → _vincular_cliente_catalogo(nome, telefone)
       → PedidoEntrega(cliente_nome=..., cliente=cli, ...)
PDV: entrega_pdv_pendente_util.serializar_* → pdv_wizard.js cards
```

Testes úteis: `produtos/tests_delivery_estoque.py`, `produtos/tests_delivery_ficha.py` (mocks de `criar_pedido_catalogo_delivery`).

---

## 6. Branch `teste` — rascunhos do Renan / ChatGPT

| Pode? | Recomendação |
|-------|----------------|
| Commitar **só** HTML/CSS/MD de rascunho na `teste` | **Sim**, desde que não quebre `/catalogo/` (ex.: pasta `docs/rascunho-catalogo/` ou arquivo `.html` estático **fora** do template servido). |
| Commitar template/JS **meio pronto** servido em `/catalogo/` | **Evitar** até revisão Cursor; quebra loja de teste e confunde deploy. |
| `producao` | **Não** sem frase + senha do Renan na mesma mensagem. |

**Caminho seguro para colaboração ChatGPT:** iterar HTML em arquivo isolado (Drive ou `docs/rascunho-catalogo/*.html`); ao fechar visual, colar diff ou anexar ao chat do Cursor para merge em `catalogo_delivery.html` + JS + API.

---

## 7. Fora de escopo deste pacote

- Catálogo V3 / marcas novas não terminadas.
- Zap loja (PC2 / Evolution).
- Junção de estoque 18 produtos (`juntar_saldo_duas_chaves`).
- Migração nova **só** se modelo de pedido/cliente exigir (hoje parece **não**).

---

## 8. Critérios de aceite (resumo)

1. Mesmo telefone do cadastro **não** cria `ClienteAgro` duplicado (casos 10/11/55 cobertos).
2. PDV **Pedidos online** mostra nome do **cadastro** quando `cliente_id` ligado.
3. Checkout catálogo: passo telefone + Buscar, DDD 13 padrão, sem exigir `55` na UI.
4. Visual parte 3 (ACT-107) aplicado sem regressão de pedido real.
5. Prova: pedido teste no PcRenan (`/catalogo/`) antes de preparar corte loja.

---

## 9. Versões de referência (30/12)

- Loja live: `41882c14` — v27.26.344 (último corte: botão PDV «Enviar Zap», irrelevante para catálogo).
- Pacote catálogo telefone: **a implementar** na `teste` → checklist «só no teste» → corte sobre HEAD de `producao` na data do envio.

*Fim do brief.*