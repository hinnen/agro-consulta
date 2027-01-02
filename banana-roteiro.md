# BANANA ROTEIRO — o que ler

**Status (02/01/2027):** loja **v27.26.347**. Corte `b290400f` **no ar**. Checklist único **pronto para produção**: maquininha (venda dividida no Point) e Gestão. Corte `7356e264` em cima da loja, **v27.26.348**. Falta a loja fechar e a senha. Sem a troca da partida do painel, a Gestão não melhora. Nada foi enviado. Anel de proteína só no teste. Prova = PC local. Cartão: [`CARTAO.md`](CARTAO.md). Aberto agora: índice no topo do CHECKPOINT do `banana.md`. Histórico (não ler no dia a dia): [`docs/banana-roteiro-historico.md`](docs/banana-roteiro-historico.md).

Leitura obrigatória: **este status + §0 a §6**. Diário antigo e checklists velhos saíram daqui e estão no arquivo morto. Não ler o histórico salvo pedido daquele lote.

---

## 0. Regras duras (ler sempre)

A cópia que vale das regras duras é o `AGENTS.md`. Aqui fica o mapa curto. Se um texto velho contradisser o `AGENTS.md`, vale o `AGENTS.md`.

### 0.1 Dados no Postgres (multi-PC)

- Loja = vários PCs. Nada operacional vive só num PC, no navegador ou só no Mongo.
- **Postgres = fonte da verdade** (vínculo NF, preço, estoque, preset, filtro salvo, financeiro já migrado).
- PC local = prova. Mongo = espelho legado.

### 0.2 Git — push `teste` ao fechar entrega · produção só com senha

| Ação | Regra |
| ---- | ----- |
| **Fechar entrega** | `commit` em `teste` + `git push origin teste` — sempre, sem pedir |
| **Meio de tarefa** | Não push obrigatório |
| **Validar** | PC local (`docs/TESTE-LOCAL.md`). Render de teste **não** libera a loja |
| **Loja / `producao`** | Só frase explícita + senha na **mesma** mensagem do Renan |

### 0.3 Branch — Cloud fica em `teste`

Ficar em **`teste`**. Commit e push direto em `origin/teste`. Proibido criar ou deixar `cursor/…`, `deploy/…`, `rollback/…` ou `producao-backup-…`. No GitHub só `teste`, `producao` e `whatsapp`. `producao` só com frase + senha.

### 0.4 Checklist → preparação → loja

Três passos. **Preparar ≠ loja.**

| Passo | Momento | O que fazer |
| ----- | ------- | ----------- |
| **1** | Entrega fechada | Registrar **só no teste** no CHECKPOINT; atualizar o **índice do aberto**, o **cartão** e a linha de status deste arquivo. Não inflar diário. |
| **2** | Renan pede preparar | Juntar o lote, armar corte, status **pronto**. Loja ainda não muda. |
| **3** | Frase + senha | Só então loja. Depois: **no ar** e tirar do índice o que fechou. |

Fala do Renan: português de loja. Pergunta, ideia solta e WIP quebrado não entram no checklist.

### 0.5 Trabalho do dia (01/01/2027)

- Um chat só para o Agro Consulta. Chat longo não pede chat novo.
- Mesma sessão: **não reler** o que já leu se o arquivo não mudou.
- Chat longo: ler o **cartão** + grep estreito. Banana inteiro **não** é degrau de chat resumido.
- IA local Ollama no PcRenan (`http://127.0.0.1:11434`, modelo `qwen2.5-coder:7b`, pasta `D:\Ollama`). Se a IA local **da tarefa** não responder: **parar** e pedir ao Renan para arrumar. Não seguir sozinho.
- Em cada resposta, lembrar o Renan **só** do passo da hora.
- Sem `DATABASE_URL` da loja. Sem produção sem frase + senha.

---

## 1. Todo chat — ordem fixa

```
1. Ler CARTAO.md (status, aberto, regras em poucas linhas)
2. Ler ESTE arquivo: linha de status + §0 a §6
3. banana.md: topo curto + §0 se a tarefa pedir regra
4. CHECKPOINT: primeiro o índice do aberto; depois grep estreito (tela, pacote, FL-xxx)
   → no máximo 5 blocos ### 
   → proibido abrir o CHECKPOINT inteiro
   → loja, teste, deploy ou PDV sozinhos não servem de busca
5. Seguir fluxograma §2
6. Se faltar contexto → escada §4
```

Mesma sessão: não reler o que já leu se o arquivo não mudou.

**Não** ler o banana inteiro salvo §5. **Não** ler o arquivo morto no dia a dia.

---

## 2. Fluxograma por tarefa

Escolha o ramo. Leia na ordem; pare quando tiver contexto suficiente.

### 2.1 Qual módulo / tela?

| Se a tarefa é sobre… | Ler em `banana.md` | Extra |
| -------------------- | ------------------ | ----- |
| **PDV** | `### 4.2` | CHECKPOINT: termo da tela ou do pacote |
| **Cadastro ERP / Gestão de Produtos** | `### 4.6` | CHECKPOINT: `cadastro`, `gestão` |
| **NFC-e / cupom fiscal** | `### 4.3` | `docs/NFCE-PRODUCAO.md` se SEFAZ |
| **Vendas / devolução** | `### 4.3` + `### 4.4` | CHECKPOINT: `devolução`, `FL-017` |
| **Clientes / fiado** | `### 4.5` | CHECKPOINT: `fiado`, `cliente` |
| **Entrada NF** | `### 4.7` | CHECKPOINT: `entrada`, `NF` |
| **NF-e saída 55** | CHECKPOINT: `NFE-SAIDA` | `docs/PLANO_TELA_EMISSAO_NFE_55.md` |
| **Estoque** | `### 4.8` | `docs/ESTOQUE_AGRO_FONTE_DA_VERDADE.md` |
| **Compras** | `### 4.9` | CHECKPOINT: `compras` |
| **Lançamentos / CP / CR / DRE** | `### 4.10` | CHECKPOINT: `Lançamentos`, `CP` |
| **Caixa** | `### 4.11` | CHECKPOINT: `caixa` |
| **RH** | `### 4.12` | ajuda: `rh/templates/rh/includes/rh_help_agents.html` |
| **Home / BI** | `### 4.1` | CHECKPOINT: `BI`, `dashboard` |
| **Relatórios** | `### 4.1` | CHECKPOINT: `relatórios` |
| **Entregas** | CHECKPOINT: `entrega`, `FL-006` | |
| **WhatsApp lojas** | `### 4.16` | CHECKPOINT: `WhatsApp` |
| **Tarefas** | CHECKPOINT: `Tarefas` | |
| **Fotos produto** | CHECKPOINT: `FOTOS-PRODUTO` | |

### 2.2 Tipo de mudança

| Se for… | Ler também |
| ------- | ---------- |
| **Layout / visual** | `### 4.14` · preferências de tela do `AGENTS.md` |
| **Só backend / dados** | § do módulo |
| **Prova** | Topo do banana · `docs/TESTE-LOCAL.md` — PC local |
| **Loja** | Parar. Sem frase **e** senha: não sobe |
| **Desvinculação / migração** | `### 4.15` + docs do assunto, por trecho |
| **`.env`** | `banana.md` `## 5` |

### 2.3 Árvore rápida

```
Tarefa
 ├─ Loja? → parar até frase + senha
 ├─ Módulo conhecido? → §2.1 (+ §2.2 se visual)
 ├─ Só pergunta? → cartão + índice + grep estreito
 └─ Não sei o módulo → §4 do banana (mapa) + índice → ainda falta? → perguntar; não ler banana inteiro
```

---

## 3. Índice e palavras-chave do CHECKPOINT

1. Ler o **índice do aberto** no topo do CHECKPOINT (só no teste, pronto, pendência).
2. Grep com **1–3 termos estreitos** (tela, pacote, FL-xxx). No máximo **5** blocos `###`.
3. `loja`, `teste`, `deploy` ou `PDV` sozinhos **não** servem.

Item que fechou sai do índice no mesmo dia.

---

## 4. Escada se faltou contexto

| Degrau | Quando | Ler |
| ------ | ------ | --- |
| **A** | Cartão + §2 não bastou | `## 4` do banana (mapa dos módulos), por trecho |
| **B** | WIP financeiro / desvinculação | Blocos `### WIP` / `### PRÓXIMO` do assunto |
| **C** | Incidente citado | Grep CHECKPOINT pela versão ou FL-xxx |
| **D** | Chat longo / perdeu o fio | `CARTAO.md` + resumo da sessão + índice + grep estreito. **Não** banana inteiro |

---

## 5. Quando ler `banana.md` INTEIRO

- Renan pediu *«lê o banana inteiro»* ou *«contexto completo»*
- Loja com vários pacotes **ainda em conflito** depois dos trechos
- Desvinculação Mongo / migração Postgres em andamento, e os trechos não fecharam

Chat resumido pelo Cursor **não** autoriza banana inteiro. Caminho: cartão + índice + grep estreito.

---

## 6. Manutenção (assistente)

| Evento | Atualizar |
| ------ | --------- |
| Status mudou (só no teste / pronto / no ar / pendência) | Linha de status daqui + `CARTAO.md` + índice do CHECKPOINT |
| Item fechou | Tirar do índice no mesmo dia |
| Novo módulo grande | Linha na tabela §2.1 |
| Mudança na regra de leitura | Este arquivo + rules + `AGENTS.md` |
| Entrega / decisão | Bloco novo no CHECKPOINT; não reescrever o banana inteiro |
| Histórico | Não apagar. Diário e checklist velho ficam em `docs/banana-roteiro-historico.md` |

Não duplicar WIP neste arquivo — só o mapa de leitura.
