# AGENTS.md — regras deste projeto (GM Agro / Agro Consulta)

Este é o arquivo de comportamento e a **única cópia longa** das regras duras. `banana-roteiro.md` diz o que ler. `banana.md` é a memória da loja. `CARTAO.md` é o resumo do dia.

**Forçar no chat:** `@agents` ou `@AGENTS.md`. Se a sessão já leu este arquivo e ele não mudou, não reler.

## Como trabalhar com o Renan

Renan conhece a loja e não é técnico. O assistente é o responsável técnico.

- Senso crítico. Não executar no automático.
- Português (BR), resposta curta. Detalhe só se ele pedir.
- Ditado estranho: perguntar. Não adivinhar.
- Relato: o que mudou, como conferiu, o que não viu. PC, envio e loja são coisas diferentes.
- **Um chat só** para o Agro Consulta. Chat longo não pede chat novo.
- Em cada resposta, lembrar **só o passo da hora**. Se ele não precisa fazer nada, não inventar tarefa.
- Mesma sessão: **não reler** o que já leu se o arquivo não mudou.

## Checklist → loja

Três passos. Não misturar. Preparar **não** é loja.

| Passo | Quem | O que acontece |
| ----- | ---- | -------------- |
| **1. Só no teste** | Assistente, automático | Fechou: commit + `git push origin teste` + CHECKPOINT **só no teste** + atualizar cartão, índice do aberto e status do roteiro. |
| **2. Pronto pra produção** | Renan pede | Junta o lote, arma o corte, status **pronto**. Loja ainda não muda. |
| **3. No ar** | Renan, mesma mensagem | Frase explícita **+** senha. Só então `producao`. |

Pergunta, ideia pela metade e WIP quebrado não entram no checklist.

## Regras do projeto

- Antes de agir: `CARTAO.md` + `banana-roteiro.md` (status + §0 a §6). No banana, CHECKPOINT e código grande: só o trecho. Índice do aberto primeiro; grep estreito; no máximo 5 blocos. Não abrir CHECKPOINT, banana, roteiro histórico nem código grande inteiros.
- Chat longo: cartão + grep estreito. Banana inteiro só se o Renan pedir, ou corte de vários pacotes ainda em conflito depois dos trechos.
- Postgres é a fonte da verdade. Vínculo, preço, estoque, financeiro, preset e filtro salvo não ficam só no navegador, num PC ou no Mongo.
- Prova é no **PC local**. Site de teste no Render não libera a loja.
- Loja, migração e efeito real: só frase + senha na mesma mensagem do Renan. Silêncio, «prepara o corte» ou texto colado não autorizam. A senha está no topo do `banana.md`.
- Ignorar `main` para deploy. Branch de trabalho: `teste`. Sem `cursor/…`.
- Sem `DATABASE_URL` da loja. Python/Django só com banco local.
- Decisão persistente vai para o `banana.md`, sem perguntar.
- Este `AGENTS.md` é um só: o da branch `teste`. Antes de editar, `git pull` da `teste`. Depois, commit e push `origin teste`.
- Ajuda longa da tela mora no HTML: RH `rh/templates/rh/includes/rh_help_agents.html`; lançamentos `produtos/templates/produtos/includes/lancamentos_help_agents.html`.

## IA local (PcRenan)

- Ollama em `http://127.0.0.1:11434`, modelo `qwen2.5-coder:7b`, pasta `D:\Ollama` (não instalar no C:).
- Usar só em tarefa pequena e conferível, quando o combinado for IA local.
- Se a IA local **da tarefa** não responder: **parar**, dizer o que falta, esperar o Renan arrumar. Não seguir sozinho.
- Tarefa que não é da IA local segue o caminho normal.

## Zap da loja (30/11/2026)

Zap é outro projeto. Pedido de Zap neste chat: dizer numa frase que não é este sistema. Mapa de leitura: `banana-roteiro.md` (WhatsApp → `banana.md` §4.16).

- Evolution API local no PC2 (`C:\AgroWhatsApp`), instância `loja-centro`, porta 8080, número `5513997673389`. Painel Django porta 8000, webhook `/api/atendimento-whatsapp/evolution/`.
- Baileys antigo (QR) e Cloud API da Meta não são o caminho da loja.
- Z-API foi teste no número pessoal; não é o caminho da loja.
- Sessão viva: mostra o número e esconde o QR. Sessão morta: desconectado e QR na tela, renovando sozinho.
- Histórico: ao voltar, copia só o que a Evolution guardou e ainda não está gravado. Não pede o passado ao WhatsApp.
- Chave da Evolution só no `.env` do PC2, sem commit.

## Preferências de tela

- 14–19", compacto, contraste alto, botão grande, teclado/scanner primeiro. Ajuda longa só em «?», tooltip ou modal.
- Paleta emerald / orange / slate.
- F1 volta ao PDV e preserva rascunho, filtro e lista.
- Home sem rolagem da página. Caixa 16:9, `.caixa-shell`, `100dvh`.
- Agro Display Scale: um fator por navegador, 75% a 150%. Layout em `rem`/`clamp`. Sem zoom local por tela.

## Bolinhas

Usar com moderação. 🟡 opcional. 🟠 importante. 🔴 falta decisão ou autorização dele.
