# Cofrinhos no Repasse — corte isolado, pronto para produção

**Ainda não enviado.** Abrir o Repasse não calcula cofre. O botão **Atualizar cofrinhos** enfileira o cálculo fora do PDV. `GET /api/repasse-vila/calc/` lê o snapshot. Migração **0170** é obrigatória.

Base obrigatória: `6504e6d1a77e872a53e64df75fbc701a9add12d1` (loja v27.26.238). Alvo de versão no corte: **v27.26.241** (arquivo `VERSION` da `teste`).
Não usar o `models.py` nem o `urls.py` inteiros da `teste` (catálogo / WhatsApp / NF-e).

## Antes da janela

1. Com `teste` atualizado: `git fetch origin producao teste` e `bash scripts/prep_repasse_cofrinhos_1712.sh`. O script consulta a ponta da loja, monta só os arquivos do pacote (7 campos no modelo, 2 rotas, migrate 0170, job, overlay, JS, batch do mapa de produtos, `skip_obrigacao`) e cria um objeto Git local: zero push, deploy ou troca de branch. Se a base divergir, **pare e refaça**.
2. O SHA impresso é o candidato. `models.py` do corte deve ter **7 linhas** novas; `urls.py` só `cofrinhos/status` e `cofrinhos/atualizar`. Conferir `git diff --stat 6504e6d1 <candidato>`.
3. Prova no candidato, worktree destacada, dados descartáveis. Não apontar scripts para banco, sessão ou serviços da loja. Não abrir o overlay na loja neste preparo.

## Janela mínima — só após autorização explícita com senha no mesmo pedido

Pausa combinada Centro e Vila, sem venda/repasse/fechamento no meio. Gerar de novo o candidato e conferir a base. Somente se autorizado: `git push origin "$candidato:refs/heads/producao"` (sem force; sem merge de `teste`; sem outra branch remota). Acompanhar Render Live no SHA certo.

O build aplica **0170**. Smoke: `/healthz` `ok`; badge da versão nova; JS versionado; **Ctrl+F5**; PDV → Mais → Repasse abre sem travar; cofres só depois de **Atualizar cofrinhos**. Sem PIN, sem confirmar, sem lançar venda. Tempo de build real não foi medido neste preparo.

## Volta

Se falhar, manter a pausa. Após autorização: revert do candidato sobre a base `6504e6d1`, fast-forward para `producao`. Não desfazer 0170 nem movimento de caixa por Git.

## Provas deste preparo (VM, não loja)

- `verify_cofrinho_calc_job_path.py` → `VERIFY_COFRINHO_CALC_JOB_OK` (POST não calcula no pedido; segundo clique reusa; GET calc leve).
- `verify_repasse_vila_path.py` → needles ampliados, **308/308**.
- Overlay PDV **190/190**.
- Não existe `verify_overlay_fiscal_ncm_batch.py` neste checkout.
- `verify_repasse_resposta.js` é do corte anterior de aviso; não é prova deste pacote.
- Isolado vs `6504e6d1`: 7 campos; 0170; job + comando; views; 2 rotas; JS + botão; batch overlay; `skip_obrigacao`. Sem catálogo/WhatsApp no `urls`.
- Não comprovado: overlay aberto na loja, tempo no Render, concorrência real no Postgres, PIN 9999 contra ambiente local (não havia runserver autenticado nesta prova).
