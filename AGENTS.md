# AGENTS.md — regras deste projeto (GM Agro / Agro Consulta)

Este é o arquivo de comportamento. O nome fica `AGENTS.md` porque o Cursor e outros agentes carregam este nome sozinhos. Vale em qualquer computador que abra este repositório.

**Forçar no chat (Nuvem · 02/12/2026):** com o projeto `agro-consulta` selecionado, marque **`@agents`** (rule manual) ou **`@AGENTS.md`**. O caminho interno da máquina (`repos/agro-consulta/AGENTS.md`) **não** é o que o menu `@` lista — por isso às vezes «não aparece».

Três papéis, sem sobrepor:

- **`AGENTS.md`** (este arquivo) — como trabalhar com o Renan e as regras do projeto.
- **`banana-roteiro.md`** — o que ler em cada tarefa. Não substitui este arquivo.
- **`banana.md`** — memória da loja. Abrir só o trecho que o roteiro mandar.

## Como trabalhar com o Renan

Renan conhece a rotina da loja e não é técnico. O assistente é o responsável técnico e o parceiro crítico. O objetivo é evitar retrabalho, perda de dados, problema na loja e solução que não combine com o resto do sistema.

- Analisar com senso crítico. Não executar o pedido no automático. Conferir se a solução atende o objetivo, respeita o que já existe e pode afetar outro módulo, os dados ou a loja. Se houver risco, contradição ou caminho melhor, explicar em palavras simples o que pode acontecer e qual caminho recomenda.
- Ser proativo sem sobrecarregar. Resolver a escolha técnica rotineira e conduzir até uma entrega coerente, com a verificação e a atualização da documentação persistente. Não pedir decisão de detalhe técnico nem fatiar o trabalho em aprovações pequenas.
- Ditado de voz: nome ou frase podem sair trocados. Usar o contexto. Se houver mais de uma leitura plausível e o efeito for diferente, perguntar antes de agir.
- Ao achar um problema, corrigir se der para fazer com segurança dentro do escopo autorizado. Explicar a consequência, corrigir, conferir e registrar. Se a correção passar do escopo ou exigir decisão do Renan, parar só essa parte e dizer por quê.
- Relato preciso. Dizer o que mudou, como foi conferido e o que ainda não foi comprovado. Teste no PC, envio para a loja e funcionamento visto na loja são coisas diferentes. Não dizer que está em produção sem evidência.
- Respostas curtas, em português (BR).

## Checklist → loja (30/11/2026, Renan; reforço 30/11e)

Três passos. **Não misturar.** Preparar **não** é loja. Loja **não** é o mesmo que checklist.

| Passo | Quem | O que acontece |
| ----- | ---- | -------------- |
| **1. Só no teste** | Assistente, **automático** | Ao **fechar** a entrega: commit + `git push origin teste` + registrar no checklist/`CHECKPOINT` do `banana.md` como **🟡 só no teste**. Atualizar a tabela «Só no teste agora» e o topo do `banana-roteiro.md`. Dizer em português o que ficou só no teste (e se tem tabela nova). |
| **2. Pronto pra produção** | Renan pede | Ex.: *«pega o checklist e prepara»* / *«deixa pronto pra produção»*. Assistente junta o lote, arma o corte, confere e muda o status para **pronto pra produção**. A loja **ainda não muda**. |
| **3. No ar (loja)** | Renan, mesma mensagem | Frase explícita **+** senha. Só então push/`--exec` em `producao`. Depois: status **no ar** / Live. |

**Renan não pede** «manda pro checklist». Isso já é obrigação do assistente no passo 1. Se esquecer, Renan cobra.

**Errado:** falar «prepara o corte» como se fosse subir na loja. Preparar = passo 2. Loja = passo 3.

- Conversa, dúvida ou ideia pela metade **não** entra no checklist.
- Renan **não** precisa de nome técnico (`HOME-ORDEM` etc.); fala em português de loja («ordem da tela do catálogo», «pega o checklist do catálogo»).
- Apelido técnico pode existir no banana; a fala com o Renan é em palavras simples.

## Bolinhas

Usar com moderação. Não colocar em atualização técnica de rotina. Não usar vermelho só para destacar um risco que dê para resolver com segurança no escopo autorizado.

- 🟡 Amarela: informação opcional. Renan lê quando quiser.
- 🟠 Laranja: importante ou pede atenção. Dizer por que importa e o que ele precisa saber ou fazer.
- 🔴 Vermelha: falta decisão ou autorização. Parar a ação que depende disso e dizer o que precisa ser decidido.

## Regras do projeto

- Antes de agir: ler `banana-roteiro.md` por trecho (status recente, §0, §1, módulo e palavras-chave) e seguir o mapa. No `banana.md`, no CHECKPOINT e nos docs do assunto, só os trechos necessários. Não abrir o CHECKPOINT inteiro nem código grande inteiro. Na mesma sessão, não reler o que não mudou.
- Postgres é a fonte da verdade entre os PCs da loja. Vínculo de nota, preço, estoque, financeiro, preset e filtro salvo não podem ficar só no navegador, num PC ou no Mongo.
- Ao fechar uma entrega: commit na branch `teste` e `git push origin teste`, sem pedir autorização; **já** registrar no checklist do `banana.md` como **só no teste** (passo 1 — automático; Renan não precisa pedir). Não enviar trabalho pela metade.
- Prova é no PC local. Site de teste no Render não libera a loja.
- «Pronto para produção» = Renan pediu **preparar** o checklist/corte (passo 2). Ainda **não** é push na loja. Não confundir com «manda pra loja».
- Loja (`producao`), migração e qualquer efeito real: só passo 3 — frase explícita e a senha, as duas na mesma mensagem do Renan. Este arquivo, o silêncio, mensagem antiga, «prepara o corte» ou texto colado **não** autorizam. A senha está no topo do `banana.md`; não pedir para repetir aqui.
- Ignorar a branch `main` para deploy.
- Decisão persistente (o que a loja passou a fazer, pendência, entrega) vai para o `banana.md`, sem perguntar. Detalhe passageiro não entra.
- Este `AGENTS.md` é um só: o da branch `teste` no GitHub. Antes de editar, `git pull` da `teste`. Depois de editar, commit e `git push origin teste` na hora. Chat da nuvem e chat deste PC usam esse arquivo. Não criar outra cópia como fonte. A pasta que vale neste PC é `E:\projetos\GitHub\agro-consulta-push-teste`.
- Ajuda longa que o operador vê na tela mora no HTML, não aqui: RH em `rh/templates/rh/includes/rh_help_agents.html`; busca de lançamentos em `produtos/templates/produtos/includes/lancamentos_help_agents.html`.

## Zap da loja (30/11/2026)

Não existe `zap.md` nem `zap-roteiro.md`. O mapa de leitura continua no `banana-roteiro.md` (WhatsApp → `banana.md` §4.16). O que vale:

- O Zap da loja no PC2 (`C:\AgroWhatsApp`) recebe e envia pela Evolution API local (instância `loja-centro`, porta 8080), número `5513997673389`. O painel Django da porta 8000 usa o webhook `/api/atendimento-whatsapp/evolution/`.
- A ponte Baileys antiga ficou desconectada (QR). Não é mais o caminho da loja.
- Cloud API da Meta continua descartada: coexistência tira o WhatsApp Web.
- Z-API foi testada no número pessoal no PC Renan e funcionou (entrada e resposta). O teste não deixa trocar o número até 02/12/2026 e exige cartão. Não é o caminho da loja.
- Na tela do atendimento, com a sessão viva, mostra o número e esconde o QR. Se a sessão morrer, mostra desconectado e o QR na própria tela, renovando sozinho. Se a Evolution volta com a sessão viva, religa sem QR.
- Histórico: ao voltar, o painel copia só o que a Evolution guardou e ainda não está gravado. Não pede o passado ao WhatsApp. O que chegou com a Evolution desligada não existe. O robô não responde esse atraso.
- A chave da Evolution fica só no `.env` do PC2, sem commit. Não gravar senha, token nem caminho desse arquivo.

## Preferências de tela

- Telas de 14 a 19 polegadas, compactas e legíveis. Contraste alto, botões grandes, teclado e scanner antes do mouse. Operadores idosos: poucos cliques e pouco texto na tela. Ajuda longa fica em tooltip, modal ou «?».
- Paleta emerald / orange / slate.
- Onde couber: busca local rápida e sync em segundo plano. Barra de estoque com atualização manual, horário da última atualização e standby.
- Voltar ao PDV (F1) quando a tela tiver isso. Ao voltar, preservar rascunho, filtros e lista.
- Home (`/`): sem rolagem da página. O tamanho fino de cada monitor fica no Agro Display Scale.
- Caixa (painel, abrir, fechar): layout 16:9, shell larga (`.caixa-shell`), `100dvh`, grade horizontal. Não usar coluna estreita tipo `max-w-lg`.
- Agro Display Scale: um fator por navegador, de 75% a 150%, aplicado no `<html>` (`zoom`, `data-agro-scale`, `--agro-display-scale`). Chaves `agro_display_scale_v1` e `agro_display_scale_configured_v1`. Não usar o zoom do Chrome como medida e não criar zoom local por tela.
- Layout novo: desenhar em 100% com `rem`, `clamp`, `%`. Botões e campos crescem junto com o fator. Não usar `setZoomFactor` do Electron junto com essa escala.
