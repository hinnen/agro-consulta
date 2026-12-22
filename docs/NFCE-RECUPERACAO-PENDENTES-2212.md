# NFC-e 65 — recuperação administrativa do erro SHA1 (21–22/12/2026)

**Histórico do corte v27.26.324:** não republicar. O Render rejeitou esse corte por conflito no grafo de migrações. A versão da assinatura **v27.26.320** continuou atendendo a loja durante a falha. Veja a correção v27.26.325 abaixo. Nenhuma transmissão fiscal foi feita.

## Retry v27.26.325 após a falha de build

- **Publicado:** [Render `dep-dclc5tff3r2c73duv4e0`](https://dashboard.render.com/web/srv-d6rhp8ua2pns73aht0eg/deploys/dep-dclc5tff3r2c73duv4e0) Live às **15:36:28 (São Paulo), 22/12/2026**. Banco passou de 234 a 235 migrações aplicadas; só `0171`, com tabela, FK e índice de piloto confirmados. `/healthz`, `/pdv/` e `/consulta/` responderam 200; as duas páginas mostraram **v27.26.325**. Sem teste fiscal real ou sessão autenticada de Consultar vendas.
- Corte falho `2f7c53721afc1388f5ae6aa292b09fdecd0e1bdf`; Render `dep-dclc3se7bikc73e6jpo0`, `build_failed` às 15:31:45 (São Paulo). Django viu duas pontas (`0165_catalogo_frete_bairro` e `0171_nfce_reemissao_auditoria`). A ponte `0168` presente na `teste` não fazia parte do corte. Não foi aplicada migração.
- Corrigir **apenas** a dependência da `0171`, esperando pelas duas pontas existentes (`0165` e `0170`); sem trazer outro arquivo de migração ou código de catálogo. Corte fast-forward `7d9c238d2d221f8b23243550b78655119dad5bb0`, árvore `246ce426594d9f2ce64d8e87fa42ee8f7552d3d4`, pai no corte falho. Os únicos dois caminhos do retry são `0171` e `VERSION`; o diff total contra `003a7643` continua com os mesmos 13 caminhos.
- No Postgres descartável foram reproduzidos os **234 nomes** aplicados na loja, sem copiar vendas: plano antigo falhou com o mesmo conflito; novo plano mostrou só a `0171`, aplicada com sucesso. Depois, nenhum passo restante; permanecem a venda fictícia e a tabela de auditoria vazia. A árvore de volta **v27.26.320** também ficou sem passos pendentes sobre esse estado. Regressões: 54 passaram e 1 skip em cada checkout.
- Para reproduzir o retry, obtenha o corte falho e o commit da `teste` identificado pela mensagem `fix(fiscal): encadeia migração da recuperação NFC-e v27.26.325 [skip render]`. Em worktree destacada no SHA falho, aplique `git diff --binary 618a4b4e290e26aefe0e38f20f6738b5d2ae9b2d <commit-teste> -- VERSION produtos/migrations/0171_nfce_reemissao_auditoria.py` com `git apply --index`. Compare a árvore acima. Para recriar o SHA (se ainda não publicado), use exatamente o autor e committer do bloco histórico, datas `2026-12-22T15:32:00-03:00`, pai no corte falho e mensagem `fix(fiscal): encadeia a migracao 0171 no corte v27.26.325`.
- Volta continua sendo a árvore `003a7643053a6355fd7825f6e434082106952f18`, artefato Render `dep-dclbph59fdbs73f3qp90`, sujeita a autorização específica. Não desfaça a migração de auditoria; após piloto, preserve também o bloqueio até conciliar.

## Reproduzir o candidato histórico sem publicar

Em checkout limpo, com a origem oficial e Git capaz de ler `teste` e `producao`. O bloco só lê os remotos e grava objetos/checkout locais. Se mudar a ponta de produção ou qualquer verificação falhar, pare e revalide o recorte. Não use `--exec` nem um script de deploy.

```bash
set -euo pipefail
git fetch origin teste producao
base=003a7643053a6355fd7825f6e434082106952f18
origem_teste=5061fd98bc10dbad8298c22f1064c83c025d279c
test "$(git rev-parse origin/producao)" = "$base"
# Um único commit público, filho direto do checkpoint anterior da teste.
fonte=$(git log --format=%H --fixed-strings \
  --grep='feat(fiscal): recuperação administrativa NFC-e 65 [skip render]' \
  "$origem_teste..origin/teste")
test "$(git rev-parse "$fonte^")" = "$origem_teste"
test "$(git show "$fonte:VERSION")" = 27.26.324
paths=(
  produtos/apps.py
  produtos/management/commands/reemitir_nfce_pendentes.py
  produtos/migrations/0171_nfce_reemissao_auditoria.py
  produtos/models.py
  produtos/nfce_config_util.py
  produtos/nfce_emissao_lock.py
  produtos/nfce_reemissao_pendentes.py
  produtos/nfce_sp_emissao_util.py
  produtos/nfce_venda_util.py
  produtos/tests_nfce_reemissao_pendentes.py
  produtos/views.py
  produtos/views_nfce.py
)
corte=$(mktemp -d)
git worktree add --detach "$corte" "$base"
git diff --binary "$origem_teste" "$fonte" -- "${paths[@]}" | git -C "$corte" apply --index
git show "$fonte:VERSION" > "$corte/VERSION"
git -C "$corte" add -- VERSION
git -C "$corte" diff --cached --check
diff -u <(printf '%s\n' VERSION "${paths[@]}" | LC_ALL=C sort) \
  <(git -C "$corte" diff --cached --name-only | LC_ALL=C sort)
tree=$(git -C "$corte" write-tree)
test "$tree" = 3e1e2a75dd95bcfd9391a73df3bc3b08f6302c4c
candidato=$(env GIT_AUTHOR_NAME='Agro Consulta' GIT_AUTHOR_EMAIL='fiscal@agroconsulta.invalid' \
  GIT_COMMITTER_NAME='Agro Consulta' GIT_COMMITTER_EMAIL='fiscal@agroconsulta.invalid' \
  GIT_AUTHOR_DATE='2026-12-22T15:00:00-03:00' GIT_COMMITTER_DATE='2026-12-22T15:00:00-03:00' \
  git -C "$corte" -c commit.gpgsign=false commit-tree "$tree" -p "$base" \
  -m 'prep(fiscal): NFC-e 65 recuperacao administrativa de pendentes v27.26.324')
test "$candidato" = 2f7c53721afc1388f5ae6aa292b09fdecd0e1bdf
```

São 13 caminhos, incluindo VERSION, um teste e uma migração. Não inclui dependências, assinador, NF-e 55, outras entregas ou documentação no corte. As mudanças em views só compartilham a trava da venda com reemissão manual e devolução; não criam rotas ou telas. O comando não dispara as importações de inicialização da aplicação.

## Ordem operacional futura — não autorizada por este documento

1. Obter autorização separada para implantação e migração. Confirmar backup, plano do banco (só `0171` pendente), Postgres direto ou *pool* de sessão, versão da loja e todos os processos do PDV no mesmo código novo antes de rodar o comando. Durante a troca, combinar a pausa com Renan se não for possível garantir que nenhum worker antigo ainda emite. Não pausar por iniciativa própria. Após Live, conferir SHA/versão/healthz/PDV e tela de consulta sem gravar; a publicação não reemite nada.
2. Contabilidade valida janela legal, datas dos cupons, dados fiscais, a situação de cada venda e histórico por emitente, inclusive eventuais tentativas no ERP, logs e numeração. O legado guarda somente **um documento**, substituído por novas tentativas; o erro SHA1 prova que a tentativa desse registro parou antes de transmitir, não prova que nunca houve outra chave. Qualquer outra chave ou evidência tem de ser conciliada separadamente antes de incluir a venda. Se não houver prova suficiente, marque `--excluir-id ID` (repetível) no plano; **não aprove um lote contendo venda incerta**. Não deixe operadores reemitirem/devolverem as vendas selecionadas durante a janela administrativa.
3. Planejar na própria instância autorizada, sem transmissão, com `DEBUG` desligado e arquivo privado. A janela usa a data da venda em São Paulo, termina no fim do dia pedido ou no instante congelado se o fim ainda não passou. O registro do erro tem de estar no recorte. O manifesto contém IDs internos, totais por dia/loja/motivo, distribuição dos lotes e impressões HMAC; não contém CPF, CNPJ, chaves ou XML. Vale 24 horas, só naquele banco/instância. Não editar nem compartilhar fora da operação.

   ```bash
   umask 077
   python manage.py reemitir_nfce_pendentes --inicio 2026-12-21 --fim 2026-12-22 \
     --lotes 4 --dry-run --saida manifesto.json
   ```

4. Obter autorização explícita do piloto de **cada loja presente** no plano, com SHA256 do arquivo, ID e número do lote daquele ID. A referência contábil deve ser um código interno sem dados pessoais; apenas sua impressão HMAC é gravada. O piloto conta no próprio lote e só cabe um por loja no mesmo manifesto. Se passar, Renan confere o cupom e a venda original em cada caixa envolvido; não recriar a venda para testar.

   ```bash
   # Só após autorização específica do piloto.
   python manage.py reemitir_nfce_pendentes --manifesto manifesto.json \
     --aprovar-sha256 "$SHA_APROVADO" --lote "$LOTE_PILOTO" --piloto "$ID_PILOTO" \
     --confirmar-contabil --referencia-contabil "$REF_PILOTO"
   ```

5. Após prova no caixa, obter nova autorização por lote e SHA. Rodar um lote por vez, contabilizar a saída e conferir os resultados antes do próximo. O mesmo piloto já autorizado não retransmite. Manifesto vencido exige novo plano e autorização; nunca delete a trilha para que uma venda volte a ser elegível.

   ```bash
   # Só após autorização específica deste lote e da prova no caixa.
   python manage.py reemitir_nfce_pendentes --manifesto manifesto.json \
     --aprovar-sha256 "$SHA_APROVADO" --lote "$LOTE_APROVADO" \
     --confirmar-contabil --referencia-contabil "$REF_LOTE" --confirmar-prova-caixa
   ```

## Se parar ou precisar voltar

- Consulta da chave antiga só prossegue com `217` verificável no ambiente/UF e com a chave exata na resposta. Se o serviço omitir a chave, o comando para. Reserva e resultado são duráveis. A nova chave fica gravada **antes do POST**; só há um POST de autorização e só protocolo coerente com chave, ambiente e digest autoriza a substituição do documento. 204, 539, timeout, resposta incompleta, falha parcial ou nova execução inconclusiva **não geram outra chave**. Venda, estoque, pagamentos, movimentos de caixa e financeiro não são regravados.
- Em exceção, pare o lote. No registro protegido `NfceReemissaoAuditoriaAgro`, confira o estado e ambas as chaves com o responsável. Em 204/539 investigue também o número e eventual chave indicada pela SEFAZ. Se houver autorização não gravada, encaminhe a correção fiscal do documento original; não emita outro. Se a tentativa seguir indeterminada, mantenha o bloqueio inclusive no PDV. Não apague linhas, reinicie numeração nem altere manualmente o manifesto. Arquivos e logs operacionais não devem expor chaves ou dados fiscais.
- **Volta do código**, se autorizada e **antes de qualquer tentativa administrativa**: base `003a7643053a6355fd7825f6e434082106952f18` (**v27.26.320**). Não reverta a migração aditiva; preservá-la é compatível com a base. Se já houver tentativa, a base antiga **não enxerga o bloqueio**: não volte a servir o PDV com a base antiga até reconciliar as vendas ou preparar uma reversão que preserve a trava. Nada é revertido por este procedimento local.

## Prova isolada

Postgres local, cadastro e certificado fictícios, sem rede externa: montagem/assinatura/XSD e persistência reais; transporte substituído por respostas simuladas da SEFAZ. **54 passaram, 1 skip, em cada árvore** (`teste` e corte), incluindo os **11 novos** da recuperação e as suítes NFC-e loja, assinatura/cancelamento, DF-e e TLS. System check do Django sem problemas. Foram cobertos: dry-run sem gravação, outras causas e histórico incerto, CPF/CNPJ/sem identificação, emitente por loja, lote/piloto/validade, devolução concorrente, bloqueio no emissor manual/automático, 204/539/timeout, protocolo incompatível e retomada após queda antes/depois de gravar o documento. Sem prova fiscal real ou homologação. A migração `0171` foi aplicada no schema sintético; a cadeia antiga de migrações não foi certificada.
