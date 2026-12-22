# NFC-e — candidato de hotfix definitivo (22/12/2026)

**Só na branch teste. Não publicar sem validação no ambiente teste e autorização explícita.**

- Causa: SignXML 5.5.1+ bloqueia RSA-SHA1 durante sign(), mesmo com override de check_deprecated_methods(). O erro exato foi reproduzido com 5.6.1.
- PL_010f e PL_010h fixam RSA-SHA1 e digest SHA-1; SHA256 foi rejeitado pelos dois schemas locais. Não alterar o algoritmo.
- Novo adaptador restrito em produtos/sefaz_signxml_util.py usa XMLSec 1.3.18 e lxml 6.1.1 (mesma libxml2 2.14.6 nos wheels testados). Não usa monkey patch nem muda política global. Mantém API e os algoritmos do perfil fiscal.
- SignXML removido das dependências de execução; sua versão 5.6.1 também conflita indiretamente com o requests==2.32.5 do projeto. Não atualizar requests por conta deste hotfix.
- O template XMLSec cria whitespace entre tags; é removido antes de assinar, pois o serializador fiscal já existente o removeria depois e invalidaria SignedInfo.
- Prova em Python 3.13 Linux, dependências instaladas em ambiente isolado sem SignXML: 7/7 regressões com funções reais de assinatura extraídas dos módulos da branch teste (sem banco): NFC-e com QR Code, NF-e 55, cancelamento, Dist DF-e, adulteração, referência duplicada/externa/ausente, DTD/assinatura duplicada. Verificação XMLSec, RSA por cryptography e bloco Signature nos dois schemas. Prova adicional independente de assinatura com SignXML 5.6.1 passou para NFC-e, cancelamento e Dist DF-e. Wheels Windows x64 CPython 3.13 encontrados (não executados no Windows).
- Não foram executados o Django completo nem o teste de autorização SEFAZ. Os XMLs mínimos são apenas prova criptográfica. Nenhuma emissão real.
- Próximo: no PC/ambiente teste isolado, instalar requirements, rodar pip check, python manage.py test produtos.tests_sefaz_signxml e testes fiscais existentes; conferir Render teste e autorizar emissão/cancelamento APENAS com tpAmb=2 e credenciais de homologação, sem usar banco da loja. A autorização da loja é uma etapa separada.
- Sem migração nova. Corte para produção deve ser isolado a esta correção, não merge de teste. Conferir pending NFC-e em leitura e regularizar só com autorização. Se o novo componente não passar em homologação, considerar hotfix provisório 5.5.0 com revisão de dependências.
