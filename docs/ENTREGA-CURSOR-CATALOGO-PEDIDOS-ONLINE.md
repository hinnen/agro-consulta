# Entrega ao Cursor · catálogo, fretes e pedidos online

## Base e escopo

- Base de produção consultada em 09/12/2026. `27d31010df7a1e0e41384c84c932c7b9afe24aee`.
- O pacote começa na ponta de `teste` anterior ao trabalho do catálogo. `0574e7b5edb1468c99d86e95a052538838c3bbb9`.
- O patch reúne somente a operação comercial do catálogo e os trechos do PDV necessários para pedidos online. O pacote foi exercitado em uma cópia descartável do commit de produção. O Cursor deve partir da ponta de produção vigente e revisar os trechos antes de preparar seu corte.
- A branch de produção foi usada para leitura e comparação. A decisão e a execução da publicação ficam com Renan e o Cursor.

Para reconstruir o patch a partir do Git, identifique primeiro o commit final da entrega em `teste` e use o intervalo abaixo. `base`, `config` e `produtos` são os diretórios de código que contêm os trechos do pacote. As alterações de checklist ficam na documentação do teste.

```sh
git diff --binary 0574e7b5 <commit-final-da-entrega> -- base config produtos > catalogo-pedidos-online.patch
```

Na cópia de revisão baseada em produção, rode `git apply --check catalogo-pedidos-online.patch` e confira o diff completo após aplicar. Se a ponta mudou e houver conflito, adapte os trechos à versão que está na loja. Preserve as diferenças já existentes em caixa, preço, estoque e barra do PDV.

## Configuração da loja

Em **Catálogo → Gestão → Frete por bairro**, o operador define **Grátis**, **Valor fixo** ou **A combinar** por localidade. Os grupos urbano e rural organizam a tela. A tarifa não é inferida pelo grupo. Uma localidade sem tarifa cadastrada fica como **A combinar**. Reveja o texto de boas-vindas da vitrine se ele anunciar frete grátis para uma área maior que a cadastrada.

O checkout mostra a tarifa quando o bairro é selecionado. O servidor grava a tarifa vigente junto com o pedido e valida se é a mesma que o cliente viu. O comprovante distingue frete incluído, grátis e a combinar. Quando houver valor a combinar, o cliente pode falar pelo WhatsApp e o operador informa o valor acertado ao retomar. O frete efetivamente cobrado fica na venda do PDV.

## Fluxo e verificação

1. Faça um pedido de demonstração. Teste um bairro de cada tipo de frete, confirme preço no comprovante e reenvie a mesma chave para verificar que só há um pedido.
2. Abra **Pedidos online** no PDV. Confira o contador, o pedido e a ausência desse cartão no painel normal de **Entregas**. Centro e Vila veem o pedido novo. Uma loja assume e a outra deixa de vê-lo. A repetição de **Assumir** na mesma loja não imprime novamente.
3. Na loja que assumiu, use **Retomar**. Confira o cliente, os itens e preços do pedido, o frete e o total. Depois confira o fluxo de venda e o encerramento em ambiente de teste com a impressora e integração de pagamento adequadas.
4. Confirme se os pedidos antigos do catálogo também podem ser retomados e se uma entrega lançada pelo PDV continua no painel **Entregas**.

A migração `produtos.0164_catalogo_operacao` cria as três tabelas da primeira entrega. A `0165_catalogo_frete_bairro` acrescenta dois campos e mantém os pedidos existentes. Os valores antigos sem frete cadastrado ficam como **A combinar**. A rota de catálogo depende da consulta de mapas pelo servidor. Confira GPS e número do WhatsApp na publicação autorizada.

Na nuvem, 44 testes passaram na branch teste e 49 na cópia da base de produção com o patch. Em ambas as bases, o Chromium exercitou o fluxo até a tela de pagamento com banco e mercadoria de demonstração. A baixa foi testada com uma venda de teste gravada no banco. A maquininha, a impressora física e o ambiente da loja precisam de validação pelo Cursor antes da liberação.
