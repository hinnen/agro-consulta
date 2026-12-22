# NFC-e — candidato de hotfix definitivo (22/12/2026)

**Publicado: cupom NFC-e 65 (v27.26.320, `NFCE-XMLSEC-2212`).** SHA `003a7643053a6355fd7825f6e434082106952f18`; Render `dep-dclbph59fdbs73f3qp90`, Live em 22/12/2026 às **15:09:58 (São Paulo)**. `/healthz`, `/pdv/` e `/consulta/` confirmados; Consultar vendas exige conferência na sessão do operador. Nenhum cupom real emitido, reemitido ou cancelado. NF-e 55 não faz parte da liberação; homologação SEFAZ não executada.

- Causa: SignXML 5.5.1+ bloqueia RSA-SHA1 durante sign(), mesmo com override de check_deprecated_methods(). O erro exato foi reproduzido com 5.6.1.
- PL_010f e PL_010h fixam RSA-SHA1 e digest SHA-1; SHA256 foi rejeitado pelos dois schemas locais. Não alterar o algoritmo.
- Novo adaptador restrito em produtos/sefaz_signxml_util.py usa XMLSec 1.3.18 e lxml 6.1.1 (mesma libxml2 2.14.6 nos wheels testados). Não usa monkey patch nem muda política global. Mantém API e os algoritmos do perfil fiscal.
- SignXML removido das dependências de execução; sua versão 5.6.1 também conflita indiretamente com o requests==2.32.5 do projeto. Não atualizar requests por conta deste hotfix.
- O template XMLSec cria whitespace entre tags; é removido antes de assinar, pois o serializador fiscal já existente o removeria depois e invalidaria SignedInfo.
- Prova em Python 3.13 Linux, dependências instaladas em ambiente isolado sem SignXML: 7/7 regressões com funções reais de assinatura extraídas dos módulos da branch teste (sem banco): NFC-e com QR Code, NF-e 55, cancelamento, Dist DF-e, adulteração, referência duplicada/externa/ausente, DTD/assinatura duplicada. Verificação XMLSec, RSA por cryptography e bloco Signature nos dois schemas. Prova adicional independente de assinatura com SignXML 5.6.1 passou para NFC-e, cancelamento e Dist DF-e. Wheels Windows x64 CPython 3.13 encontrados (não executados no Windows).
- Não foram executados o Django completo nem o teste de autorização SEFAZ. Os XMLs mínimos são apenas prova criptográfica. Nenhuma emissão real.

## Prova integrada — 22/12/2026

- Ensaio inicial em Python 3.13.7 (versão de `runtime.txt`), Linux x86_64: `requirements.txt` completo em venv limpa. Wheels `manylinux` de `lxml==6.1.1` e `xmlsec==1.3.18`; `pip check` sem conflitos. Paridade libxml2 **2.14.6** compilada e carregada nos dois módulos; libxmlsec **1.3.13**. Wheels Windows x64 CPython 3.13 baixados, sem execução no Windows. O log do Render de produção registrou o Python **3.14.3 padrão**, com ambos os wheels CPython 3.14 instalados; nenhuma migração foi aplicada.
- Revalidação do corte em Python **3.14.3** isolado, sem conexão com a loja: `pip check` OK, libxml2 **2.14.6** compilada e carregada em lxml/XMLSec, **41/41** testes de assinatura, emissão/reemissão NFC-e 65 e manifestação DF-e. Sem alteração de configuração do Render.
- `manage.py check`: 0 problemas na `teste` e no corte. As duas árvores rodaram em Postgres 16 descartável via socket Unix, sem rede externa, sem `.env` nem credenciais reais. Uma instalação limpa por migrações parou em `0065_plano_conta_agro_cadastro` nas duas árvores (seed consulta `exibir_pdv` antes da migration `0085`). No SQLite, a criação já parava em `0039` (`NfceNumeracaoAgro` ausente no estado histórico). Nenhuma migração foi alterada. Para provar os fluxos fiscais, repetimos as suítes em Postgres com o esquema gerado pelos modelos atuais, `TEST.MIGRATE=False` somente em configuração descartável externa ao repo.
- Suítes abaixo. **Teste: 78 casos, 77 OK, 1 skip. Corte: 90 casos, 68 OK, 6 falhas de asserção, 15 erros e 1 skip.** O skip é o TLS ao Ambiente Nacional (rede isolada). O bloco `Signature` e o XML completo das duas provas de emissão/reemissão passaram no PL_010f em ambas, e também no PL_010h onde existe (`teste`); nenhum XSD foi alterado.
- Os **2/2** novos testes executam o código real pós-venda e o endpoint autenticado **Reemitir sem identificação**, com Postgres, certificado fictício e `tpAmb=2`. A resposta HTTP da SEFAZ foi simulada; o XML presente no SOAP é assinado, tem QR, não inclui destinatário e passa no XSD. A autorização simulada grava protocolo e substitui o erro SHA1; repetir a ação reutiliza o documento, sem outra venda, outro cupom ou outra chamada HTTP. No mesmo ensaio, a base `a9943604` com SignXML 5.6.1 falhou nos dois fluxos com `SHA1-based algorithms are not supported for signing`, antes do transporte.
- As 21 falhas de NF-e 55 foram reproduzidas com a base `a9943604` intacta: 43 casos, 22 OK, as mesmas 6 falhas e os mesmos 15 erros. A montagem chama `produtos.reforma_tributaria_sn_util`, ausente na base; outros testes pedem funções de emitente/CFOP/quantidade e JS que a base também não contém. Não trazer esse pacote pelo corte de assinatura.
- Render `My Workspace`: sem serviço ou preview de teste, portanto sem build aplicável a conferir. Homologação SEFAZ **não executada**: sem ambiente autorizado e isolado disponibilizado (`tpAmb=2`, sem dados e sem credenciais da loja). Nenhum envio fiscal.

| Suíte / fluxo | `teste` | Corte | O que foi verificado |
| --- | ---: | ---: | --- |
| `tests_nfce_loja` (NFC-e 65) | 28/28 | 28/28 | Montagem do XML, emissão manual/automática e contratos de reemissão: lock, aviso e teto HTTP. |
| `tests_sefaz_signxml` | 9/9 | 9/9 | 2 fluxos integrados NFC-e 65 acima, 4 provas de assinatura (65 com QR, 55, cancelamento e DF-e) e 3 regressões. Não cobre autorização ou cancelamento reais. |
| `tests_dfe_manifestacao` | 4/4 | 4/4 | Ciência simulada (evento 210210/status 135), tentativa de baixar XML, não repetir manifestação e rota. |
| `tests_nfe_saida_util` | 31/31 | 22/43 | Corte com exatamente as mesmas 6 falhas e 15 erros da base anterior ao hotfix. |
| `tests_nfe_ean_opcional` | 3/3 | 3/3 | Correspondência de produto na entrada de NF-e. |
| `tests_sefaz_ssl` | 2 OK, 1 skip | 2 OK, 1 skip | Bundle local; prova TLS externa não executada. |

O XMLSec corrige o bloqueio de assinatura do SignXML, não as falhas de montagem da NF-e 55. Em um trabalho separado, o menor reparo de emissão 55 a validar é restaurar a dependência do motor RT-SN já importada em `6c9bc7c3`, mantendo a geração dos novos grupos desligada enquanto o XSD da base for PL_010f. Para fechar também as outras falhas, alinhar os trechos correspondentes de emitente/CFOP, quantidade decimal e JS com os contratos já testados na base; não presumir que só recuperar o módulo limpa os 21 casos. A 65 pode ser priorizada independentemente: suas duas provas completas funcionam na própria base do corte sem o módulo faltante. O assinador é compartilhado: a unidade de assinatura da 55 e do DF-e passou; a emissão completa da 55 não foi comprovada e não é liberada por este corte.

## Handoff de publicação — `NFCE-XMLSEC-2212`

Registro do preparo e da volta. O envio abaixo já ocorreu para `003a7643053a6355fd7825f6e434082106952f18`; **não repetir o push**.

| Checkpoint | Identificador |
| --- | --- |
| Loja antes do hotfix — base e volta | **v27.26.315** · `a9943604998d5204d2339222701e58e3c9367de4` · Render: `dep-dcknuo68bjmc73f3da10` |
| Fonte fiscal publicada em `origin/teste` | **v27.26.320** · `1dc740ede6457558f38d730b036c048a58273a20` |
| Árvore fiscal já testada | `b677d689f0c20ba260a8ef9f0011b28079c68288` · commit local original `003a7643053a6355fd7825f6e434082106952f18`, **não necessário** para reconstruir |
| Commit apenas documental deste handoff em `teste` | **v27.26.321** · não entra no corte |

### 1. Conferência local — sem autorização de loja

Em Bash, num clone novo de `hinnen/agro-consulta` e sem mudanças locais. Só há leitura do GitHub (`fetch`/`ls-remote`); não há push de teste, chamada ao Render ou execução de migrações. Interromper ao primeiro erro; base diferente exige refazer e revalidar o corte, não trocar o hash no comando.

```bash
set -euo pipefail
base=a9943604998d5204d2339222701e58e3c9367de4
anterior=d9ae254a5f27d626128cf1b1ffd1cdb14ba863a7
fonte=1dc740ede6457558f38d730b036c048a58273a20
arvore=b677d689f0c20ba260a8ef9f0011b28079c68288
rotas=(
  VERSION docs/HOTFIX-NFCE-XMLSEC-2212.md
  produtos/nfce_sp_emissao_util.py produtos/sefaz_dfe_client.py
  produtos/sefaz_signxml_util.py produtos/sefaz_xml_fiscal_util.py
  produtos/tests_dfe_manifestacao.py produtos/tests_nfce_loja.py
  produtos/tests_sefaz_signxml.py requirements.txt
)

test -z "$(git status --porcelain)"
git fetch --no-tags origin \
  refs/heads/teste:refs/remotes/origin/teste \
  refs/heads/producao:refs/remotes/origin/producao
test "$(git rev-parse origin/producao)" = "$base"
git merge-base --is-ancestor "$fonte" origin/teste
test "$(git rev-parse "$fonte^^")" = "$anterior"
test "$(git show "$base:VERSION")" = 27.26.315
test "$(git show "$fonte:VERSION")" = 27.26.320
git switch --detach "$base"

patch=$(mktemp)
trap 'rm -f -- "$patch"' EXIT
# O patch fiscal vem da teste .318 → .320, mas a loja parte da .315.
# Aplique o patch sem VERSION e copie somente o blob fiscal testado de VERSION.
git diff --binary "$anterior" "$fonte" -- "${rotas[@]}" ':(exclude)VERSION' > "$patch"
test -s "$patch"
git apply --index --check --binary "$patch"
git apply --index --binary "$patch"
git restore --source="$fonte" --staged --worktree -- VERSION
git diff --cached --check
diff -u <(printf '%s\n' "${rotas[@]}" | LC_ALL=C sort) \
  <(git diff --cached --name-only "$base" | LC_ALL=C sort)
test -z "$(git diff --cached --name-only "$base" -- ':(glob)**/migrations/**')"
test "$(git show :VERSION)" = 27.26.320
test "$(git write-tree)" = "$arvore"
test "$(git ls-remote --exit-code origin refs/heads/producao | cut -f1)" = "$base"
printf 'DRY_OK base=%s arvore=%s VERSION=27.26.320\n' "$base" "$arvore"
```

O documento que vai na árvore da loja é o da **fonte fiscal fixada**, não esta revisão de handoff. Não usar `HEAD` da `teste`, merge, cherry-pick do commit de documentação nem branch ou tag de preparação.

Conferido em 22/12/2026 em clone novo, sem o commit local original: `DRY_OK` com os dez arquivos, árvore fiscal acima e sem migrações; `VOLTA_DRY_OK` com árvore `9c338110fe881b1df3b1d3f7201dac3ac3bc8290` idêntica à da base. Sem push nem chamada à loja.

### 2. Envio — só após frase explícita e senha na mesma mensagem

1. Refazer a conferência acima. Confirmar no Render, sem alterações, se `Sistvale - Produção` está saudável na base, se não há outro deploy ativo e se o deploy anterior está disponível para volta. Se Git, Render ou versão divergirem, parar. Conferir se o build vigente espera executar `migrate`/bootstrap; o corte não traz migração nova, mas o Blueprint chama esses passos. Não rodá-los manualmente e não prosseguir se houver migração pendente fora do pacote.
2. Em janela calma, **antes do push**, combinar pausa com os operadores das duas lojas: não finalizar vendas, reemitir nem cancelar cupom. Aguardar as operações em andamento concluírem e conferir na lista qualquer venda que tenha ficado com resposta incerta; não refazer venda para sanar cupom pendente. A etapa de apenas conferir o corte não exige pausa.
3. Na mesma sessão da etapa 1, criar um commit destacado com **um único pai** e a árvore aprovada: `corte=$(git commit-tree "$arvore" -p "$base" -m 'fix(fiscal): NFC-e XMLSec v27.26.320')`. Confirmar `git rev-parse "$corte^" "$corte^{tree}"` contra base e árvore; o hash desse commit pode diferir do commit local original. Consultar novamente `git ls-remote --exit-code origin refs/heads/producao`; se ainda for a base, enviar **uma vez, sem force**: `git push origin "$corte:refs/heads/producao"`. Não disparar build manual se já houver auto-deploy para o mesmo commit.
4. No Render, guardar ID do deploy e conferir que ele aponta para o **hash enviado**. Se não houver deploy automático, confirmar a configuração e só iniciar manualmente o deploy desse commit após a autorização da loja. Acompanhar build, instalação dos wheels e logs de inicialização até `Live`; build concluído sozinho não é prova de que a loja virou. Se ficar `build_failed`, `update_failed`, entrar outro commit ou aparecer erro inesperado, não liberar o caixa nem repetir o envio às cegas.
5. **Smokes sem gravar:** `GET /healthz` retorna 200 `ok`; com login da loja, atualizar o `/pdv/` sem descartar carrinho e conferir **v27.26.320**, abrir Consultar vendas sem editar e conferir somente a situação de um cupom existente (`GET /venda/<id>/nfce/`, sem CPF/documentos no relato). Conferir nos logs do deploy ausência de erro novo de importação/libxml2/XMLSec. Esses smokes não comprovam autorização SEFAZ. **Não** finalizar venda de teste, clicar Reemitir/Cancelar ou acertar fila antiga nesta operação sem autorização separada.
6. Só liberar as vendas após versão e smokes confirmados. Registrar o hash publicado, ID/estado do Render, resultado dos smokes e horário São Paulo no CHECKPOINT; manter NF-e 55 como pendência separada.

### 3. Volta — somente com autorização para voltar a loja

Se a correção causar falha material, manter a pausa e confirmar no Render qual versão continua servindo. Não mexer em notas ou base de dados. Se `origin/producao` ainda é **exatamente** o corte enviado, montar **um novo commit de volta** (sem force) com a árvore do checkpoint e pai no corte:

1. Reconsultar `git ls-remote --exit-code origin refs/heads/producao` e comparar com o hash publicado; se já houver outro commit, parar para não desfazer entrega alheia.
2. Obter a árvore anterior com `arvore_volta=$(git rev-parse "$base^{tree}")`; criar `volta=$(git commit-tree "$arvore_volta" -p "$corte" -m 'revert(fiscal): restaura v27.26.315')`. Confirmar `git rev-parse "$volta^" "$volta^{tree}"`, `git diff --exit-code "$base" "$volta"` e `git show "$volta:VERSION"` = **27.26.315**. Só então `git push origin "$volta:refs/heads/producao"`.
3. Acompanhar o novo deploy pelo hash de volta. Se for necessária a restauração do artefato anterior pelo painel Render, usar a autorização da volta e confirmar o deploy anterior pelo hash/ID do quadro; não disparar duas voltas concorrentes. Repetir os smokes para **v27.26.315** antes de liberar. A volta restaura o código, não desfaz vendas ou documentos já gravados e **reintroduz o problema antigo de assinatura do cupom**.
