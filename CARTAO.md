# Cartão — Agro Consulta

Leitura curta do dia. Detalhe: `AGENTS.md` · mapa: `banana-roteiro.md` · aberto: índice no topo do CHECKPOINT.

## Status (02/01/2027)

- Loja: **v27.26.345**
- Branch de trabalho: `teste`
- Prova: PC local, Chrome `http://127.0.0.1:8000`
- Loja só com frase + senha na mesma mensagem

## Aberto agora

Ver o índice no topo do CHECKPOINT (`banana.md`). Só o que está **só no teste**, **pronto** ou **pendência**. Item fechado sai no mesmo dia.

- GPS do catálogo: ensaio em HTTP pode não liberar a localização do celular. Não foi testado no aparelho.
- Relatório Por saco / Por pacote e venda do pacote na aba Estoque: só no teste.
- Os 19 códigos com id diferente da ficha: só no teste.
- Lista do Delivery: salvar sem marcar a ficha separada. Só no teste.
- Lista do Delivery: grafia da marca, inclusive maiúscula e minúscula. Só no teste.

## Regras duras

- Postgres é a verdade. Dado da loja não fica só no navegador, num PC ou no Mongo.
- Fechou entrega: commit + push `teste` + **só no teste**. Preparar ≠ loja.
- Prova no PC. Render de teste não libera a loja.
- Branch `teste`. Sem `cursor/…`. Sem produção sem frase + senha.
- Sem `DATABASE_URL` da loja neste trabalho.
- Um chat só. Chat longo lê este cartão + grep estreito. Não reler o que a sessão já leu.
- IA local Ollama no PcRenan (`D:\Ollama`, `http://127.0.0.1:11434`, `qwen2.5-coder:7b`). Se a IA local da tarefa não responder: parar e pedir ao Renan para arrumar.
- Em cada resposta, lembrar só o passo da hora.
