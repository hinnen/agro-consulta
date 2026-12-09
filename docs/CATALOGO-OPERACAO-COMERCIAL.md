# Operação comercial do catálogo

## Gestão do catálogo

O checkout entrega somente em Jacupiranga, SP. O cliente escolhe um dos bairros ou localidades urbanas e rurais já cadastrados no Agro Consulta.

Em **Catálogo → Gestão → Área atendida**, deixe a lista vazia para atender todas as opções cadastradas. Para restringir a entrega, adicione uma linha por localidade no formato `SP; Jacupiranga; Bairro/localidade`. A lista define a cobertura. As condições de frete grátis ou pago são uma decisão separada.

Se o GPS confirmar Jacupiranga, o checkout guarda o ponto no mapa e preenche o bairro reconhecido. Se faltar o bairro, o cliente pode selecionar a opção na lista. Se o GPS não confirmar o município, o formulário manual continua disponível. Use o nome da estrada ou do sítio e preencha o número como `S/N` quando necessário.

O botão mostra uma rodinha e indica se está buscando o GPS ou conferindo o endereço. A consulta parte do servidor. O Agro Consulta tenta o Google Maps quando há chave configurada e usa o Nominatim como alternativa. Na prévia do Codex, a política de internet precisa permitir `nominatim.openstreetmap.org` se for esse o serviço usado. A configuração da prévia é independente do Render. Depois de uma publicação autorizada, confira o GPS no catálogo publicado para confirmar o acesso do servidor ao serviço de mapas.

No comprovante, **Falar com a loja no WhatsApp** abre uma conversa com o número do pedido na mensagem. O catálogo usa o WhatsApp cadastrado na Gestão e, quando ele está vazio, usa o contato de entregas do Agro Consulta. O cliente decide se envia a mensagem.

## Frete e atendimento da loja

Em **Catálogo → Gestão → Frete por bairro**, defina **Grátis**, **Valor fixo** ou **A combinar** para cada localidade. A divisão urbano/rural organiza a lista e cada escolha é manual. A tarifa fica gravada no pedido. Com **A combinar**, o total do checkout mostra apenas os produtos até a loja acertar o frete.

O botão **Pedidos online** fica no PDV, ao lado de **Entregas**. Antes de uma loja assumir, as duas conseguem ver o pedido. Depois de assumir, **Retomar** carrega o pedido para registrar o pagamento. Quando o frete estiver a combinar, o PDV pede o valor acertado. As entregas lançadas no PDV ficam em **Entregas**.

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
