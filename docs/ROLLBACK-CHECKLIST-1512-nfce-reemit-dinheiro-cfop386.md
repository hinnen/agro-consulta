# Rollback — NFC-e reemit dinheiro + CFOP×CSOSN (v27.26.203)

**Volta:** `git push origin 5e125e7474d1389076f18bedc40f00ed8f07d3e8:producao` (frase + senha na mesma mensagem).

**Loja antes do corte:** v27.26.202 @ `5e125e74` (CSOSN 500/900 emit + UX reemit bloqueado).

Sem migrate.

**O que some no rollback:** emitir/reemitir cupom em venda **dinheiro** sem `nfce_solicitada` no painel; correção **CFOP×CSOSN** no motor (rejeição SEFAZ **386** em itens 900 com CFOP 5405).