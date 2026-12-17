# Repasse no PDV — corte isolado, pronto para produção

**No ar desde 17/12 às 14:36:47 (São Paulo).** Render `dep-dci1qt8n74is73bi8ea0`. Smoke público: `/healthz` ok, PDV v27.26.238 e JavaScript idêntico ao candidato. Nenhuma movimentação. A migração `0169` foi confirmada antes do envio por consulta somente leitura. Somente o ajuste de `401e75c863e3ea1db81c34b034610a682bb22453`.
Base obrigatória: `f5b65cebfd7355ac269c60cb6de45eacfda2c372` (loja v27.26.234).
Candidato v27.26.238: `6504e6d1a77e872a53e64df75fbc701a9add12d1`, árvore `f27cbcdaa605d5504cb6b5a1ee2cbe7d200e7a09`.

## Antes da janela

1. Com `teste` atualizado, buscar `git fetch origin producao teste` e rodar `bash scripts/prep_repasse_pdv_1712.sh`. Confirme o SHA acima. O script consulta a ponta da loja antes e depois, compara os arquivos com o patch original e cria só um objeto Git local: zero push, deploy ou troca de branch. Se a base divergir, **pare e refaça** o preparo.
2. O corte contém três arquivos de implementação do Repasse, dois verificadores e `VERSION`. Não inclui HTML/CSS, outro pacote, modelos, rotas ou migrações. A `0169` já faz parte da base; conferir aplicação na loja em leitura, por log de build, ou `python manage.py showmigrations produtos` no ambiente autorizado. Não executar migração manual para este corte. Se a `0169` não estiver aplicada, investigar antes de liberar o repasse.
3. Faça a prova no candidato, em worktree destacada, com dados descartáveis. Não apontar scripts de teste para banco, sessão ou serviços da loja.

## Janela mínima — só após autorização explícita com senha no mesmo pedido

Deixe o preparo e a prova prontos antes da pausa. Combine a pausa com Centro e Vila num intervalo sem finalização de venda, repasse ou fechamento em andamento. Logo antes do envio, gere novamente o candidato e confira se a base ainda é a mesma. Somente se autorizado, avance `producao` com `git push origin "$candidato:refs/heads/producao"` (sem force; não faça merge de `teste` e não crie outra branch remota). Acompanhe até o Render indicar Live para o SHA correto.

Smoke sem transferência: `/healthz` retorna `ok`; `/pdv/` mostra v27.26.238 e referencia `pdv_repasse_vila.js?v=6504e6d1a77e`; após recarga completa nos PDVs, abrir **Mais → Repasse**, conferir valores/Histórico e fechar voltando ao PDV. Não confirmar, digitar PIN nem lançar venda de teste. A abertura pode atualizar o cache de cálculo por comportamento já existente; não movimenta caixa. Se o status for incerto, confira o histórico e não repita uma movimentação. Retome a operação depois de conferir o novo código nos dois PDVs; tempo de build real não foi medido neste preparo.

## Volta

Se falhar, manter a pausa e conferir se o remoto é exatamente o candidato. Após autorização para a volta, gerar em checkout destacado um `git revert --no-edit "$candidato"` e verificar que `git diff --exit-code f5b65ceb HEAD` não mostra diferença. Enviar somente esse revert por fast-forward para `producao`, acompanhar Live, `/healthz` e o PDV. Se a ponta mudou, não reverter automaticamente. Sem reverter `0169`, sem restaurar banco e sem desfazer repasse financeiro por Git.

## Provas deste preparo

- Candidato gerado sobre a ponta remota constatada, com diff de seis arquivos; aplicado no índice isolado, o patch reverso recompôs exatamente a árvore da base. O script rejeitou argumento de execução e base divergente simulada.
- Respostas simuladas (6), caminho Repasse Vila (280/280), overlay Repasse (190/190), Mais (31/31), pilha PDV (23/23) e timeout do PDV (13/13). Smoke do candidato no Django: `/healthz`, `/pdv/`, versão, referência JS e rota; nenhum movimento.
- Em SQLite descartável, a prova confirmou os dois sentidos, mesma chave sem duplicar, conflito, saldo insuficiente, caixa fechado, rollback e maior percentual histórico com registros reais no banco de teste. Schema criado dos modelos atuais; migrações históricas completas e locks concorrentes do Postgres não foram exercitados.
- Verificadores legados têm limites: Fechar após repasse já apontava na base duas notificações esperadas como uma e uma referência antiga ao AGENTS; verificações dependentes do operador real não passaram sem cadastro da loja. O mock legado de percentual assume a consulta por dia que o patch substituiu; a prova em banco descartável executa a agregação nova. Não houve teste de repasse real, latência no Render nem comprovação da causa do relato.
