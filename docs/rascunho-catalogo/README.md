# Catálogo delivery · telefone, recompra e conferência no caixa

Entrega para revisão do Grok/Cursor na branch `teste`, a partir de `a6199135`. A implementação está nos arquivos do sistema. O [brief anterior](../BRIEF-CATALOGO-TELEFONE-VISUAL-CHATGPT.md) registra a proposta inicial. Renan autorizou aplicar no teste e deixar a revisão para o Grok. Produção intacta.

## Finalização em três telas após 37aa550b

WhatsApp → localização → endereço e pagamento. São etapas exclusivas do mesmo diálogo. Na recompra com dados lembrados, começa na localização. O formulário de endereço fica oculto até a escolha. A permissão é pedida apenas ao tocar em Sim. Em caso de recusa, use a opção Não. Voltar na entrega reabre a localização e restaura os dados anteriores ao GPS. Voltar novamente permite corrigir o telefone. Trocar o número limpa os dados da outra pessoa.

Prova na nuvem com Chromium em 360 × 780, GPS e respostas simulados. Conferidos os dois caminhos, recusa, resposta atrasada após escolher Não, navegação de volta, envio, recompra e esquecimento. 34 testes Django passaram. Sem nova migração. Repetir no celular físico e no PC Renan.

## Revisão de ruas e GPS após 58671cf9

Em cada compra, inclusive com endereço lembrado, o catálogo pergunta “Você está no local da entrega?”. Apenas “Sim, usar minha localização” pede o GPS. O navegador controla a permissão e pode lembrar a escolha anterior. Usar HTTPS ou localhost. Recusar permite preencher manualmente ou manter o destino salvo. Não é obrigatório responder para concluir manualmente.

- Digite “José” para ver ruas com esse nome, inclusive José Bonifácio no Centro. Digite “Cajamar” para ver rua fora do Centro. Confira o título, o bairro e o botão Escolher. Ao escolher, o foco vai para o número. Alterar o bairro atualiza as opções. Lista local: [ruas-jacupiranga.md](ruas-jacupiranga.md).
- Simule permissão negada, demora enquanto o cliente digita e mudança de ideia. A resposta antiga deve ser ignorada. Verifique se o botão de voltar restaura o endereço anterior e recalcula o frete.
- Com GPS, confira o destino exibido. Se faltar bairro, selecione a localidade. Em sítio, informe a entrada ou a porteira no complemento. GPS não garante a posição da entrada. O ponto vale para aquele pedido e não substitui a memória do navegador.
- Alterações no template e JS do catálogo, sem migração adicional. 34 testes Django de conferência, operação e auditoria passaram. Simulação de celular em Chromium com GPS e API simulados passou para escolha de rua, recusa, resposta atrasada, retorno ao destino anterior, envio com ponto e recompra. Pendente validar permissão e precisão em celular físico, inclusive na zona rural.

## Como testar em poucos minutos

1. Use o banco PostgreSQL local de teste. Confira a branch, rode `python manage.py migrate --plan`, depois `python manage.py migrate` e `python manage.py runserver`. Nunca aponte para o banco da loja. Precisa haver catálogo publicado com produto disponível e um usuário do PDV.
2. Em uma ficha de teste, cadastre o nome Renan 1403, telefone fictício 13 9900-0001, Rua José Bonifácio, 1403, Centro, Jacupiranga/SP. Em janela limpa, abra `/catalogo/`, adicione produto e avance para o pedido.
3. Cole +55 (13) 99900-0001. Veja o 13 editável e o número sem código do país. Buscar abre a pergunta de localização. Escolha Não para preencher manualmente. Digite Renan, “Jose Bon”, selecione a sugestão, confira bairro e número, marque Lembrar e conclua. O telefone não comprova identidade. Nunca usá-lo como autorização para fiado, crédito ou acesso a dados.
4. Em Pedidos online, confira nome da ficha e recebedor separado. Assuma a entrega e teste Retomar. Compare nome, endereço, frete, pagamento e impressão. O recebedor original fica em cliente_nome.
5. Mesmo navegador, nova compra. Confira o resumo, altere para 1430 sem marcar Substituir. Reabra e confira que 1403 continua lembrado. Repita marcando Substituir, depois teste Trocar cliente e esquecer dados. Verifique também GPS, área rural, correção do telefone e navegador sem armazenamento.
6. Teste as linhas da tabela abaixo com dados fictícios. A conferência é um aviso operacional. Não bloqueia a venda. Faça a conferência antes de retomar/imprimir. Se já retomou, reabra o pedido para obter os dados atuais.

| Situação | Resultado esperado |
|---|---|
| Um cadastro ativo | Vincular sem renomear. Nome da ficha no cartão e na retomada |
| Nenhum ativo | Criar somente ao concluir. Ficha nova recebe nome e telefone. Endereço fica no pedido |
| Vários ativos, mesmo com um exato | Pedido sem vínculo. Escolher após confirmar com cliente. Nenhuma duplicata automática |
| R. Jose Bonifacio vs Rua José Bonifácio | Ignorar caixa, acentos, espaços repetidos e abreviações R./Av. |
| José Bonifasio vs José Bonifácio | Semelhante. Conferir e escolher grafia da ficha ou manter pedido |
| 1430 vs 1403 ou complemento diferente | Alerta específico na mesma rua. Não corrigir por aproximação |
| Bairro ou rua diferente | Comparar os dois destinos, manter apenas no pedido ou confirmar mudança permanente |
| GPS ou legado sem dados estruturados | Conferir manualmente. Sem copiar a ficha para o pedido |

![Telefone](telefone.png) ![Localização](localizacao.png) ![Sugestão](sugestao.png) ![Duas opções](varias-ruas.png) ![Recompra](recompra.png)

Imagens do template de teste com carrinho fictício, 360 × 780. Valores ilustrativos. O fluxo conserva frete por bairro, pagamento, troco e observação existentes.

## Mapa da implementação

- `produtos/templates/produtos/catalogo/catalogo_delivery.html` e `produtos/static/produtos/js/catalogo_delivery.js` separam telefone e entrega. Buscar valida localmente. Nenhuma consulta pública retorna nome, endereço ou existência do cadastro. A API pública de consulta segue manual. Sem código pelo WhatsApp.
- Só após sucesso, com opção marcada e endereço manual, `gm_entrega_v1` no localStorage guarda nome, telefone, rua, número, bairro e complemento. Não guarda GPS, pagamento, observação ou identificador da ficha. Não há expiração automática. Em aparelho compartilhado não marcar. Quem usa o navegador pode ver. Falha de armazenamento não impede venda. O telefone salvo pelo fluxo antigo é removido.
- Decisão de interface adotada para revisão de Renan. Se ele pedir para a mãe, a próxima compra sugere a casa habitual. Substituir é opcional e desmarcado. Esquecer limpa a memória local. Não altera a ficha da loja.
- As sugestões de rua vêm da lista local em `produtos/data/jacupiranga_ruas.json` (IBGE CNEFE 2022, grafia OSM, extras antigos do Centro). Sem numeração de moradores. O campo aceita texto livre. Fonte, data e limites: [ruas-jacupiranga.md](ruas-jacupiranga.md).
- `produtos/catalogo_delivery_util.py` chama `produtos/catalogo_conferencia.py` ao enviar. Compatibilidade com máscara, 55 e celulares antigos iniciados em 6–9, preservando DDD. Não usar só sufixos nem escolher o primeiro exato em conflito. A função do Zap fica intacta. Trava transacional PostgreSQL por telefone normalizado entre pedidos do catálogo. Avaliar custo das expressões regulares na base grande.
- `produtos/models.py` e migração `0173_conferencia_catalogo` após 0172 acrescentam uma coluna JSON a PedidoEntrega, sem tabela nova. Preserva destino inicial, indicador de novo cadastro, decisões, IDs dos operadores e ficha de endereço anterior quando substituída. Registro antigo recebe objeto vazio. Não reverter a migração com dados sem backup, pois a reversão elimina a coluna.
- `produtos/entrega_pdv_pendente_util.py` prepara cartão e retomada. `pdv/views.py` fornece URL e permissão ao PDV. `produtos/templates/produtos/pdv_wizard.html` atualiza a versão do JS. `produtos/static/produtos/js/pdv_wizard.js` monta os avisos e botões. Similaridade de rua a partir de 0,85 só orienta. Número e complemento são conferidos separadamente.
- `produtos/urls.py` e `produtos/views.py` registram POST autenticado `api_pdv_conferir_catalogo`. Ações vincular, pedido, cadastro (apenas grafia da rua semelhante) e atualizar. A última exige staff ou permissão produtos.change_clienteagro e confirmação explícita. Substitui campos estruturados, limpa mapa e referência rural antigos, usa CEP do pedido se houver e mantém o CEP da ficha quando o pedido manual não traz CEP. Não muda frete nem destino do pedido. A operação trava registros e rejeita segunda decisão. Antes da loja, revisar permissões reais dos operadores e conferir substituição de CEP, mapa e referência rural.

## Evidências da nuvem e pendências

```sh
python manage.py test produtos.tests_catalogo_conferencia produtos.tests_catalogo_operacao produtos.tests_catalogo_auditoria produtos.tests_delivery_estoque produtos.tests_delivery_ficha produtos.tests_entrega_pdv_overlay produtos.tests_catalogo_ruas --keepdb --noinput
node --check produtos/static/produtos/js/catalogo_delivery.js
node --check produtos/static/produtos/js/pdv_wizard.js
node scripts/verify_pdv_catalogo_carimbo.js
node scripts/verify_catalogo_ruas.js
```

68 testes Django passaram, incluindo os sete de `produtos/tests_catalogo_conferencia.py`. Sintaxe JS e as 10 verificações de carimbo passaram. Chromium com template renderizado, arquivos locais e respostas simuladas confirmou telefone, sugestão, compra, entrega ocasional, recompra e esquecimento. Quatro ações do cartão foram exercitadas isoladamente com POST simulado. Os testes Django exercitam o servidor e PostgreSQL separado. Não houve prova integral com o caixa real, impressora ou PC Renan.

`node scripts/verify_pdv_catalogo_funcoes.js` deu 9 acertos e 7 falhas de preço parcial, carimbo e sincronização entre abas. A saída foi idêntica com o JS original de a6199135. Investigar em tarefa separada. ACT-107 conferido em 31/12 no `/catalogo/` local: Adicionar e Ver tamanhos não colam na borda; unidade no carrinho já é linha leve; foto aparece na lista e na ficha. A ficha granel ganhou folga para o aviso de mínimo não ficar atrás do total. Fazer a prova no PC Renan antes de preparar qualquer corte.
