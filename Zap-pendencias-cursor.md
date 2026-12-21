# Zap de ensaio · Horários e nove falhas para conferir com o Cursor

**21/12/2026 · PcRenan · pasta `E:\projetos\zap teste\agro-consulta` · branch `zap-teste`**

Renan quer poder testar os horários na prática. As nove falhas abaixo já apareciam em `3d9d824b`, antes dessa opção. Os testes que falham estão intactos em `produtos/tests_atendimento_whatsapp.py`. Um deles termina por falta de registro e oito encontram resultado diferente do esperado. O conjunto mistura diferenças de preparação, expectativas antigas e um risco que merece revisão prioritária. Não há evidência de nove incidentes na loja.

## Como retomar no Cursor

Leia `AGENTS.md`, `banana-roteiro.md`, o trecho atual do Zap em `banana.md`, `Zap.md` e o início de `Zap-documentacao.md`. Confirme pasta, branch, alterações locais e presença de `28cc5f30` antes de editar. Preserve o que encontrar de outros trabalhos. Trabalhe apenas no ensaio. A tarefa é investigar a causa de cada caso, corrigir o que for seguro e apresentar as provas a Renan. Se a correção exigir uma regra nova de negócio, explique o efeito antes de adotá-la. Nunca use dados de cliente, número real ou envio como teste.

**Primeiro, confira a ativação.** Na última verificação, o Django local na porta 8011 tinha sido iniciado antes de `28cc5f30` com `--noreload`. A revisão automática do Codex bloqueou o comando de reinício. Arquivos de tela novos são servidos mesmo com o servidor antigo. As opções de expediente ficam escondidas se a API antiga não informar os três campos. Saúde 200 e scripts 200 sozinhos são insuficientes.

- Verifique de novo qual instância está na porta e se há atendimento em andamento. Se ainda estiver desatualizada, reinicie somente o Django do ensaio pelo procedimento local autorizado, usando `.venv-ensaio\Scripts\python.exe run_zap_teste.py`. Mantenha um único ensaio, em 127.0.0.1 na porta 8011. Sem encerrar processos por nome, sem reutilizar PID anotado e sem iniciar ponte, QR ou túnel.
- No ensaio autenticado, verifique em `/api/atendimento-whatsapp/estado/` e `/api/atendimento-whatsapp/bot/` se o campo `bot` contém `contar_so_expediente`, `expediente_compartilhado` e `pausar_lembrete_fora`. Confira a engrenagem → Lojas. Na tela já aberta, recarregue antes de salvar. Evite gravar pela versão antiga, que desconhece os campos novos.
- O ensaio usava robô desligado, Centro e Vila separados, aviso de transferência ligado e nota de transferência desligada. Mantenha as escolhas de Renan. Sem migração, publicação na loja ou acesso a sessões reais.

## Mudanças que precisam continuar funcionando

| Código | Entrega |
|---|---|
| `aa75ef78` e `abc9a411` | Fila **A responder** compartilhada, prioridade por loja e espera, aviso de digitação, compatibilidade com servidor anterior. O início da espera fica em `extras.fila_desde`. Conversas antigas sem marcador usam a última entrada conhecida. |
| `32f2625a` | Prazos comuns, padrão de 5 min para atenção e 10 min para apoio. Em A responder e Resolvidas, um cliente sem loja permite escolher Centro ou Vila ao responder. Usa `loja_painel` sem aviso de transferência. Os dois comandos de repasse seguem os ajustes de aviso e nota. |
| `28cc5f30` | Relógio comum à fila e ao painel. Opções de contagem, referência de expediente e som. Preserva a escolha de cada PC para área, volume e silêncio. |

### Regras dos contadores

Em **Ajustes → Lojas → Tempos de atendimento**, as escolhas valem para as duas lojas. Os três interruptores internos ficam falsos por padrão. A opção de horário para pausas só produz efeito quando a contagem ou o som usa o expediente.

- **Contar só no expediente** desconta o tempo fechado da fila, das cores, do apoio e da ordenação antes da paginação. No painel vale para maior espera, média da 1ª resposta e alerta a partir de 30 min sem primeira resposta. Uma mensagem recebida durante o fechamento fica visível com tempo pausado. Aguardar desde 17h55, fechar às 18h e responder às 8h05 após abrir às 8h resulta em 10 min.
- **Horário da loja da conversa** usa a loja atual para todo o intervalo. Sem loja, vale o Centro. Um repasse mantém o início da pendência aberta e recalcula com a agenda de destino, podendo alterar o tempo mostrado. **Basta uma loja aberta** soma a união dos intervalos sem duplicar minutos simultâneos.
- **Pausar o lembrete** afeta só o som periódico da fila no PC. Segue a referência de horário escolhida. A contagem pode continuar corrida com o som pausado ou vice-versa. Permanecem o contador visual, a sinalização de apoio e os avisos normais de nova mensagem.
- Usa as grades semanais e as exceções de feriados já gravadas em Horário, independentemente do robô ou dos avisos de ausência. Fim do expediente encerra a contagem naquele instante. Os horários das mensagens ficam intactos. Alterar a grade ou o modo recalcula os indicadores históricos com a configuração atual. Não há histórico de agendas antigas.
- Hoje, 7 e 30 dias continuam sendo períodos do calendário. Quantidades de clientes, mensagens, atendimentos e vendas continuam contando fatos. Pendências e maior espera são da fila atual. O Centro agora inclui a pendência sem loja também no painel. A média continua usando a primeira entrada e a primeira saída humana da conversa, com a saída no período selecionado. Reações, recados e mensagens automáticas ficam fora dessa média. Não mede cada reabertura como atendimento novo.
- Os prazos de rede, PIN, digitação, filas técnicas, envio, avisos automáticos e arquivamento mantêm suas regras. A lista de espera de produtos é outro recurso.

### Onde conferir o código

Em `produtos/`, veja `atendimento_whatsapp_tempo.py` para a agenda e `atendimento_whatsapp_bot_config.py` para a gravação no JSON do Postgres do número. O salvamento parcial de `tempos_fila` só altera as opções enviadas. A configuração leve pode levar até 20 s por processo, mais o intervalo de atualização da tela. Veja `atendimento_whatsapp_fila.py`, `atendimento_whatsapp_util.py`, `atendimento_whatsapp_resumo.py` e `views_atendimento_whatsapp.py` para fila, painel e API. A tela usa `static/produtos/js/atendimento_whatsapp.js`, `atendimento_whatsapp_bot.js` e os modelos de `templates/produtos/`, especialmente `_wa_bot_painel.html` e `_wa_skin.html`.

## As nove falhas, em ordem de revisão sugerida

Os números de linha apontam para `produtos/tests_atendimento_whatsapp.py` em `28cc5f30`. Os nomes das funções de atendimento abaixo são de `produtos/atendimento_whatsapp_util.py`, salvo indicação diferente.

### 1. Duas conversas foram unidas antes da consulta de fiado

**Prioridade alta por envolver identificação de cliente.** `ConsultaFiadoWhatsAppTests.test_fiado_no_lid_com_chat_gemeo`, linha 830.

O cenário cria uma conversa com o identificador interno do WhatsApp (LID) e outra com telefone. O teste esperava duas conversas até o pedido de fiado, depois uma. Já havia apenas uma antes do pedido. Aconteceu também executando esse teste sozinho. A falha interrompe o teste antes de ele conferir a resposta financeira.

Em `processar_entrada`, confira a inferência de telefone pelo nome, `_telefone_cadastro_por_nome`, `_nomes_casam`, `_achar_conversa` e `_fundir_conversas`. O código aceita correspondência de nome completo ou início do nome em determinadas condições e procura um único cadastro compatível. O telefone inferido pode antecipar a união. Isso merece revisão porque nomes semelhantes podem pertencer a pessoas diferentes. Não foi comprovado envio indevido.

**Prova pedida.** Usar dados fictícios com homônimos, nomes parciais, telefone divergente, dois números e LID sem vínculo confirmado. Verificar a identidade antes de unir histórico e antes de consultar saldo. Nome semelhante sozinho não deve liberar informação financeira. Confirmar a união legítima com vínculo confiável. Não limitar a correção a trocar 2 por 1 no teste.

### 2. Fiado pelo telefone não encontrou o cadastro criado no teste

`ConsultaFiadoWhatsAppTests.test_fiado_pelo_zap`, linha 634.

O teste cria cliente e título de R$ 80,50. Esperava o valor na resposta e recebeu a mensagem de cadastro ausente. Passou em processo separado, com o teste original. O caminho é `montar_texto_fiado` → `_cadastro_ficha_por_telefone` → `_ficha_cadastro_por_telefone`. Esta última mantém um índice de 90 s no próprio processo. A reversão do banco entre testes não esvazia esse índice.

**Prova pedida.** Reproduzir antes e depois de criar, editar e inativar um cadastro, inclusive troca de telefone. Isolar o índice nos testes. Avaliar separadamente a atualização em uso real e entre processos. Preservar o bloqueio de cadastros ambíguos e a conferência do cliente ativo.

### 3. Fiado com LID continuou sem cadastro depois de receber o telefone

`ConsultaFiadoWhatsAppTests.test_fiado_pelo_lid_depois_do_numero`, linha 810.

A conversa começa com LID e depois recebe um telefone. A verificação de presença do número passa. A mensagem posterior ainda diz que não achou o cadastro, quando o teste esperava o nome. O teste original passou sozinho. O mesmo índice do item 2 influencia a busca.

**Prova pedida.** Confirmar em sequência a associação do telefone, a leitura do cadastro correto e o texto final. Testar com e sem telefone confiável, sem resolver coincidências de identidade só pelo nome.

### 4. Nome do perfil apareceu no lugar do nome cadastrado

`ConsultaFiadoWhatsAppTests.test_nome_do_cadastro`, linha 785.

Esperava “Maria Cadastro” e obteve “ZapNome”. Passou sozinho. Em `aplicar_nome_cadastro`, a configuração padrão prioriza cadastro, agenda, perfil e telefone. Com o índice desatualizado, a busca pode cair no perfil.

**Prova pedida.** Isolar o índice e testar as prioridades personalizadas também. Conferir se o nome muda depois da edição do cadastro. Não fixar cadastro sempre em primeiro lugar, pois há uma opção de ordem.

### 5. Histórico antigo sem conversa anterior

`ChamarHistoricoWhatsAppTests.test_aguardando_e_concluir`, linha 1095. Este é o único erro por registro inexistente.

O teste começa com uma mensagem de histórico de duas horas atrás e pede a conversa criada. O código ignora histórico antigo sem conversa existente para não repor conversas após limpeza. A consulta gera `WhatsAppConversaAgro.DoesNotExist`. Ao preparar uma conversa existente em uma cópia de diagnóstico, apareceu outra divergência. O teste esperava “nova” e recebeu “espera”. O menu do robô pode zerar não lidas e manter a pendência humana. Mais adiante o cenário também tenta responder sem loja.

**Prova pedida.** Separar histórico ignorado, histórico de conversa existente e ciclo de atendimento ao vivo. No ciclo, definir explicitamente loja e estado do robô. Verificar nova → leitura → espera → conclusão → nova pergunta → resposta humana. Preservar a regra de que leitura e menu automático não resolvem a pendência.

### 6. Histórico de ontem pareceu criar resposta do robô

`ChamarHistoricoWhatsAppTests.test_historico_nao_dispara_bot`, linha 1040.

O teste envia primeiro um “Oi” ao vivo e depois importa histórico de um dia atrás. Esperava zero mensagens automáticas no total, encontrou uma. Na reprodução de diagnóstico, já havia uma antes da importação e continuou uma depois. O caso não mostrou um envio extra provocado pelo histórico.

**Prova pedida.** Conferir os identificadores e o número de mensagens do robô antes e depois da importação, as não lidas e o início da espera. Incluir uma conversa sem menu inicial.

### 7. Mensagem antiga recebida na reconexão

`ChamarHistoricoWhatsAppTests.test_msg_antiga_como_ao_vivo_nao_dispara_bot`, linha 1076.

Depois do “Oi” ao vivo, o teste simula uma mensagem de 30 minutos atrás marcada como atual. Esperava zero mensagens automáticas e encontrou uma. Novamente a contagem ficou em uma antes e depois. `processar_entrada` reclassifica a mensagem antiga como histórico usando `BOT_AO_VIVO_SEG`.

**Prova pedida.** Comparar o estado antes e depois e testar os dois lados do limite de idade. Confirmar que uma reconexão não envia boas-vindas, não duplica mensagens e não recomeça o relógio.

### 8. Responder uma conversa resolvida sem indicar a loja

`ArquivoConversaTests.test_enviar_loja_desarquiva`, linha 1358.

O teste arquiva um contato ainda sem loja e chama `enviar_loja` sem `loja_painel`. Esperava reabertura. Recebeu “Cliente ainda não escolheu a loja.” A proteção impede atribuição silenciosa. Ao informar Centro em uma cópia isolada, a resposta reabriu a conversa. A interface de `32f2625a` já pede a loja. O teste adicional `test_resolvida_sem_loja_reabre_apos_escolha_explicita` passou.

**Prova pedida.** Manter verificações distintas para a recusa sem escolha e para a reabertura com escolha explícita. Cancelar mantém o texto e não envia aviso de transferência.

### 9. Confirmação da Vila seguida de mensagem de ausência

`BotRoteamentoTests.test_menu_depois_escolha`, linha 428.

O cliente escolhe 2. A loja ficou corretamente como Vila. O teste exige “Vila” na última mensagem, mas a última era a de loja ocupada. Na reprodução, havia confirmação de Vila no conjunto. `_acrescentar_confirma_loja` pode acrescentar ausência após a confirmação quando essa opção está ligada.

**Prova pedida.** Fixar um horário de loja aberta. Conferir a sequência com ausência ligada e desligada e testar o fluxo de loja fechada separadamente. Preservar as opções salvas de cada loja.

## Evidência e critérios para fechar

- Base `3d9d824b` com 159 testes, 150 passaram. Em `28cc5f30`, 174 testes, 165 passaram. As mesmas nove ocorrências acima. Os 29 testes específicos de fila e tempo passaram. O teste de paginação prepara o cache de configuração antes de medir a consulta, inclusive quando executado sozinho.
- Os itens 2, 3 e 4 passaram individualmente em processos novos. O item 1 continuou falhando sozinho. Em cópia temporária de diagnóstico, variei a preparação e as expectativas indicadas, sem alterar o código da aplicação nem os nove testes originais no repositório. Os 111 casos da cópia modificada passaram. É uma pista para investigação, não prova de correção.
- Provas locais usaram Django com SQLite temporário em memória, sem migrações, cache local, inicialização de integrações desligada, conexão de rede bloqueada e mídia separada. Executar os módulos `produtos.tests_atendimento_whatsapp*` juntos, depois os quatro casos de cadastro individualmente em processos separados e em outra ordem. Não rodar testes destrutivos no PostgreSQL de uso do ensaio.
- Conferência separada no PostgreSQL local do ensaio em transação somente leitura. Simulei as oito combinações dos três ajustes, nos períodos Hoje, 7 e 30 dias. Fila e soma de pendências dos dois cartões coincidiram. Nenhuma preferência foi gravada nessa conferência.
- Chrome com respostas simuladas em 1366, 1280, 390 e 320 px. Conferidos os controles, o painel, a pausa do contador, a chamada do som simulada, alterações conjuntas e preservação das opções. Ainda faltam o reinício local, validação autenticada em dois aparelhos e entrega por WhatsApp real. Não fazer envio real como parte desta revisão.
- Ao concluir, registrar para cada item se houve correção de comportamento, de preparação de teste ou de expectativa. Informar falhas remanescentes, provas e commits do ensaio. Manter a produção intocada.
