# Volta do corte 30/11c — catálogo v27.26.119

Loja antes do corte: **v27.26.116** @ `00d27d31`.

**Volta:** `git push origin 00d27d31:producao`

Só com frase + senha.

**Campo novo:** `home_primeiro` (migrate **0160**). Ao voltar o código, o campo pode ficar no banco sem uso — não apaga dado de venda/caixa. Não desfaz migrate automaticamente.
