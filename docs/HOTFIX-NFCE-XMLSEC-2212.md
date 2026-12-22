# NFC-e — candidato de hotfix definitivo (22/12/2026)

**Pronto para o cupom NFC-e 65 no critério de prova simulada (v27.26.320, `NFCE-XMLSEC-2212`). Só na branch `teste`, sem deploy. NF-e 55 não liberada; homologação SEFAZ não executada.**

- Causa: SignXML 5.5.1+ bloqueia RSA-SHA1 durante sign(), mesmo com override de check_deprecated_methods(). O erro exato foi reproduzido com 5.6.1.
- PL_010f e PL_010h fixam RSA-SHA1 e digest SHA-1; SHA256 foi rejeitado pelos dois schemas locais. Não alterar o algoritmo.
- Novo adaptador restrito em produtos/sefaz_signxml_util.py usa XMLSec 1.3.18 e lxml 6.1.1 (mesma libxml2 2.14.6 nos wheels testados). Não usa monkey patch nem muda política global. Mantém API e os algoritmos do perfil fiscal.
- SignXML removido das dependências de execução; sua versão 5.6.1 também conflita indiretamente com o requests==2.32.5 do projeto. Não atualizar requests por conta deste hotfix.
- O template XMLSec cria whitespace entre tags; é removido antes de assinar, pois o serializador fiscal já existente o removeria depois e invalidaria SignedInfo.
- Prova em Python 3.13 Linux, dependências instaladas em ambiente isolado sem SignXML: 7/7 regressões com funções reais de assinatura extraídas dos módulos da branch teste (sem banco): NFC-e com QR Code, NF-e 55, cancelamento, Dist DF-e, adulteração, referência duplicada/externa/ausente, DTD/assinatura duplicada. Verificação XMLSec, RSA por cryptography e bloco Signature nos dois schemas. Prova adicional independente de assinatura com SignXML 5.6.1 passou para NFC-e, cancelamento e Dist DF-e. Wheels Windows x64 CPython 3.13 encontrados (não executados no Windows).
- Não foram executados o Django completo nem o teste de autorização SEFAZ. Os XMLs mínimos são apenas prova criptográfica. Nenhuma emissão real.

## Prova integrada — 22/12/2026

- Python 3.13.7 (mesmo pin do Render), Linux x86_64: `requirements.txt` completo em venv limpa. Wheels `manylinux` de `lxml==6.1.1` e `xmlsec==1.3.18`; `pip check` sem conflitos. Paridade libxml2 **2.14.6** compilada e carregada nos dois módulos; libxmlsec **1.3.13**. Wheels Windows x64 CPython 3.13 baixados, sem execução no Windows.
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

## Corte candidato e volta

- Correção inicial `928210e16c99c6548235753354c8e7f560c86624`, pai `d9ae254a5f27d626128cf1b1ffd1cdb14ba863a7`. Corte destacado sobre `origin/producao` **`a9943604998d5204d2339222701e58e3c9367de4` (v27.26.315)**, também o ponto de volta; sem nova migração ou troca de base. Não houve deploy nem rollback.
- Arquivos do corte: `VERSION`, `requirements.txt`, este documento, `produtos/{sefaz_signxml_util,nfce_sp_emissao_util,sefaz_dfe_client,sefaz_xml_fiscal_util,tests_sefaz_signxml,tests_nfce_loja,tests_dfe_manifestacao}.py`. Não mesclar a `teste`. Para reconstruir localmente, confira se `origin/producao` continua na base acima, use worktree destacado nessa base e aplique, com `git apply --index --check --binary` seguido de `git apply --index --binary`, o diff binário entre o pai `d9ae254a` e a entrega `teste` v27.26.320 restrito a esses dez caminhos.
- Na próxima etapa, conferir novamente a base antes de qualquer publicação. Se houver ambiente autorizado e isolado, a homologação pode confirmar a autorização/cancelamento reais. A autorização da loja é uma etapa separada; não foi dada neste trabalho.
