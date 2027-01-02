# Cartão — Agro Consulta

Leitura curta do dia. Detalhe: `AGENTS.md` · mapa: `banana-roteiro.md` · aberto: índice no topo do CHECKPOINT.

## Status (02/01/2027)

- Loja: **v27.26.346**
- Branch de trabalho: `teste`
- Prova: PC local, Chrome `http://127.0.0.1:8000`
- Loja só com frase + senha na mesma mensagem

## Aberto agora

Ver o índice no topo do CHECKPOINT (`banana.md`). Só o que está **só no teste**, **pronto** ou **pendência**. Item fechado sai no mesmo dia.

- GPS do catálogo: ensaio em HTTP pode não liberar a localização do celular. Não foi testado no aparelho.
- Balão da proteína: já segue a cor do segmento. Sem mudança.
- Mais vendidos Por saco e Por pacote: corte `b290400f` pronto, falta senha. Loja ainda trava nesse relatório. Nada foi enviado.
- Bug 53: venda dividida no Point. Correção só no teste, vale Centro e Vila. Loja ainda pode travar nesse aviso.
- Gestão: abrir `/` não segura mais o PDV no teste. Loja ainda tem um processo só, sem essa folga. Nada foi enviado.

## Regras duras

- Postgres é a verdade. Dado da loja não fica só no navegador, num PC ou no Mongo.
- Fechou entrega: commit + push `teste` + **só no teste**. Preparar ≠ loja.
- Prova no PC. Render de teste não libera a loja.
- Branch `teste`. Sem `cursor/…`. Sem produção sem frase + senha.
- Sem `DATABASE_URL` da loja neste trabalho.
- Um chat só. Chat longo lê este cartão + grep estreito. Não reler o que a sessão já leu.
- IA local Ollama no PcRenan (`D:\Ollama`, `http://127.0.0.1:11434`, `qwen2.5-coder:7b`). Se a IA local da tarefa não responder: parar e pedir ao Renan para arrumar.
- Em cada resposta, lembrar só o passo da hora.
