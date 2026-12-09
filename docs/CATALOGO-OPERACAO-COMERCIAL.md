# Operação comercial do catálogo

## Gestão do catálogo

Em **Catálogo → Gestão → Área atendida**, cadastre uma regra por linha. Use `UF; Cidade` para atender o município inteiro, incluindo a zona rural. Use `UF; Cidade; Bairro/localidade` para limitar a uma parte da cidade. A comparação ignora acentos e diferenças de maiúsculas. A lista vazia preserva a aceitação de endereços de qualquer região.

O checkout confere o município e, quando a regra exige, a localidade. Com GPS, usa o endereço retornado pelo serviço de mapas e assinado pelo servidor. Se o serviço não identificar a região com precisão, o cliente pode digitar o endereço. No endereço manual, use o nome da estrada ou do sítio e preencha o número como `S/N` quando necessário.

A equipe precisa definir:

- Quais municípios, bairros urbanos e localidades rurais são atendidos, inclusive os nomes alternativos usados pelos clientes.
- Em quais regiões e condições a entrega é gratuita e quais terão taxa. As regras de cobertura não cobram frete.
- Quando a equipe pode confirmar uma exceção pelo WhatsApp, por exemplo para uma localidade sem endereço reconhecível.

A lista de bairros já usada no painel interno de entregas serve de referência para essa decisão. Ela não é uma definição de cobertura comercial.

## Pedidos e limites

Ao repetir um envio com a mesma chave e os mesmos dados, o servidor devolve o pedido existente. A chave e o pedido são gravados na mesma transação do PostgreSQL. O carrinho conserva a chave durante tentativas de reenvio. Uma nova compra, depois de concluir a anterior, usa outra chave.

O servidor limita tentativas por minuto usando IP e, quando disponível, navegador. Para pedidos novos, os limites são 120 por IP e 10 por navegador. GPS e indicadores têm limites separados. O endereço IP encaminhado só deve ser usado quando o proxy confiável acrescentar o endereço observado. Nesse caso, configure `AGRO_CATALOGO_PROXY_SALTOS` com a quantidade confirmada de posições confiáveis, contadas da direita do cabeçalho. O padrão usa o endereço da conexão.

O servidor usa os preços e a disponibilidade do catálogo, valida o formato do telefone, as quantidades e a forma de pagamento e ignora preços e links de mapa enviados pelo cliente. O catálogo não exige confirmação do número. Para pedidos suspeitos, a loja ainda pode confirmar o contato no fluxo normal de atendimento.

## Indicadores

A Gestão oferece períodos de 7, 30 e 90 dias. Os números começam a ser coletados quando a alteração entra em uso.

| Indicador | Como é contado |
| --- | --- |
| Visitantes | Navegadores distintos no período, identificados por cookie próprio de até 90 dias |
| Visualizações de produtos | Aberturas do painel com os detalhes do produto |
| Adições ao carrinho | Ações que aumentam a quantidade de um item |
| Pedidos iniciados | Primeira abertura do checkout do carrinho |
| Taxa de início | Percentual dos visitantes do período que abriram o checkout |

Os indicadores são estimativas. Dependem de JavaScript, cookies e conexão ativa. As visitas da equipe autenticada não entram. Os registros de indicadores não incluem nome, telefone, endereço, itens ou IP. O sistema remove registros diários antigos durante o uso, conservando uma janela de até 90 dias.

## Verificação em teste

- Antes da alteração, comparei 32 arquivos dedicados ao catálogo entre `teste` em `0574e7b5` e `producao` em `27d31010`. As definições compartilhadas de pedidos, clientes, categorias, configuração e rotas do catálogo também coincidiam.
- A migração `produtos.0164_catalogo_operacao` cria três tabelas e adiciona a lista de cobertura à configuração existente. Verificada em PostgreSQL descartável, inclusive a preservação de uma configuração legada.
- No Chromium, simulei perda da resposta depois de gravar o pedido. O reenvio retornou o mesmo pedido em telas de 390 × 844 e 1280 × 800. O teste rodou com um item fictício e endereço manual rural.
- A suíte do catálogo inclui envio concorrente, novos pedidos legítimos, cobertura por município e localidade, GPS simulado, validação do corpo, limitação, CSRF e gestão dos indicadores.
