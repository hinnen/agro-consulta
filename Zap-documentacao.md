# Zap — documentação (PC2)

Detalhe do Zap. A leitura de todo chat é o **`Zap.md`** (roteiro). Este arquivo inteiro só quando o roteiro mandar.

Vale no Cursor da nuvem e no Cursor instalado. Renan chama o detalhe com `@Zap-documentacao`. Ao fechar o assunto, atualizar este arquivo sem perguntar se mudou algo que precisa continuar valendo.

Atualizado **02/01/2027**.

02/01 · Pacote da legenda pronto, ainda sem ir à loja. Ensaio `489f9083` no ar. Além da loja `f612a34e`, só entra a leitura da legenda no anexo da imagem (`produtos/atendimento_whatsapp_util.py`). Sem migrate. Na autorização: religar só o Django do Zap da loja. Ponte não reinicia. Ficam de fora o lançador e a ponte do ensaio. Loja e PC2 não mexidos.

02/01 · Só no ensaio. Foto recebida com texto junto passa a gravar a legenda que a Z-API manda no anexo. Sem legenda, continua «[imagem]». 8011 e o link `https://wa-teste.zapsistvale.online` no ar. Prova sem WhatsApp na conversa Prova legenda. Ponte do ensaio não religada. Loja e PC2 não mexidos. Não sobe sem «pode mudar o Zap» e senha.

31/12 ~17:38 · Ensaio alinhado ao código da loja `f612a34e`. A pasta da loja no fim ficou em `7685938b`, branch `whatsapp`. O programa do ensaio já tinha a reação de grupo. O teste ficou igual ao da loja. Ficaram o lançador do ensaio e a ponte `index.js`, que a loja não recebeu. 8011 não religada: o código em execução do ensaio não mudou. `https://wa-teste.zapsistvale.online` respondeu 200. Loja e PC2 não mexidos. Sem patch novo.

25/12 ~14:35 · Ensaio alinhado ao código da loja `8d370493`, que veio do ensaio `030700bf`. A tela e o programa do ensaio já eram iguais. Ficaram o lançador do ensaio e a ponte `index.js`, que a loja não recebeu. 8011 não religada: o código do ensaio não mudou. A porta 8011 estava parada e `https://wa-teste.zapsistvale.online` não respondeu. Loja e PC2 não mexidos. Sem patch novo.

21/12 ~10:46 · Só no ensaio. A prévia da lista mostra a última mensagem, não a nota. A nota interna aparece uma vez dentro da conversa, no momento da passagem, e não fica presa no topo. 8011 religada pelo `run_zap_teste.py`. Saúde local e pública 200. Sem login, `estado/` 401. Cliente Ensaio 28: lista «mensagem nova de prova»; faixa «ja que vc ta atendendo» depois de «teste» e antes dessa mensagem, no computador e em 390 px. Som, junção por nome, conta do envio e reabrir com texto igual não foram desfeitos. Depois subiu na loja em 21/12, commit `8d370493`.

21/12 ~10:33 · Só no ensaio. A nota interna da passagem aparece dentro da conversa aberta, numa faixa «Nota interna» com o aviso de que não é mensagem do cliente. A lista continua mostrando a nota. 8011 religada pelo `run_zap_teste.py`. Saúde local e pública 200. Sem login, `estado/` 401. No ensaio, a conversa Cliente Ensaio 28 recebeu a nota de prova «ja que vc ta atendendo». A conversa Leonardo oliveira 4809 é da loja e não está no ensaio. Som, junção por nome, conta do envio e reabrir com texto igual não foram desfeitos. Ponte, QR, loja e PC2 não mexidos.

21/12 ~10:24 · Ensaio alinhado ao código da loja `1d6cb81e`, que veio do ensaio `90de8de5`. A tela e o programa do ensaio já eram iguais. Ficaram o lançador do ensaio e a ponte `index.js`, que a loja não recebeu. 8011 não religada: o código do ensaio não mudou. `https://wa-teste.zapsistvale.online` respondeu 200. Sem login, `estado/` 401. Loja e PC2 não mexidos. Sem patch novo.

21/12 ~10:11 · Só no ensaio. Mensagem nova do cliente, depois de resolver, reabre a conversa mesmo se o texto for igual ao de antes. A mesma mensagem continua sem duplicar. 8011 religada pelo `run_zap_teste.py`. Saúde local e pública 200. Sem login, `estado/` 401. Prova isolada sem WhatsApp. Tela do ensaio abriu logada. Som, junção por nome e a conta do envio não foram desfeitos. Ponte, QR, loja e PC2 não mexidos.

21/12 ~10:09 · Só no ensaio. A conversa só sai de A responder e só conta no painel depois que o envio foi aceito. Se a ponte falhar, a mensagem mostra «não saiu» mesmo enquanto tenta de novo, a conversa continua em A responder e a espera não recomeça. Confirmação atrasada, depois de pergunta nova, não tira a conversa da fila. 8011 religada pelo `run_zap_teste.py`. Saúde local e pública 200. Sem login, `estado/` 401. Prova isolada sem WhatsApp. Chrome logado abriu a tela no computador e em 390 px. Não forcei falha de envio na tela. Ponte, QR, loja e PC2 não mexidos. Texto repetido depois de resolver ficou de fora.

21/12 ~10:02 · Só no ensaio. O seletor Centro/Vila/Todas do cartão de som mexe só no som: volume, silenciar e qual fila toca. A lista A responder, a ordem, o filtro de cima e as conversas visíveis não mudam. Nome parecido não junta conversa, não escolhe destino e não libera fiado. Junta só com telefone, `@lid` já ligado ou mapa do PC. 8011 religada pelo `run_zap_teste.py`. Saúde local e pública 200. Sem login, `estado/` 401. Chrome: A responder ficou com a mesma conversa ao trocar Centro, Vila e Todas, no computador e em 390 px. Prova isolada sem WhatsApp: nomes parecidos ficaram em duas conversas; com telefone e LID juntos, viraram uma. Ponte, QR e loja não mexidos. As outras duas correções da revisão (envio sem confirmação e texto repetido depois de resolver) ficaram de fora.

21/12 · `28cc5f30` no ensaio. **Ajustes → Lojas → Tempos de atendimento** aplica a Centro e Vila uma escolha comum de tempo corrido ou só expediente, referência da loja da conversa ou de qualquer loja aberta e pausa independente do lembrete de espera. As três chaves novas do número ficam desligadas por padrão. Usam o mesmo JSON do Postgres, sem migração. Configuração e dados do ensaio preservados.

- `atendimento_whatsapp_tempo.py` calcula intervalos das grades e feriados em Horário. Independente do robô. Horários sobrepostos contam uma vez. Conversas sem loja entram no Centro. Repasse preserva o marco da espera ativa e usa a loja atual para recalcular. A agenda atual também vale para as médias históricas. A troca de modo não altera datas das mensagens.
- Aplicação na fila, classificação antes de paginar, apoio, maior espera, média da 1ª resposta e alerta de 30 min. Os totais de eventos e períodos continuam de calendário. Reações e recados não valem como resposta humana. Fora do horário, pausa de som só afeta o lembrete periódico, preserva aviso de nova mensagem e fila visível. A opção do arquivo automático, os prazos técnicos e a lista de espera de produtos são independentes.
- **Ativação local em 21/12 ~09:30.** Django do ensaio religado pelo `run_zap_teste.py` na 8011, código atual `c5c7e919` (`28cc5f30` incluso). Saúde local e pública 200. Sem login, `estado/`, `bot/` e `digitacao/` respondem 401. Túnel do ensaio estava parado e foi religado depois da saúde. Ponte, QR e loja não mexidos. Ainda falta o Renan entrar e recarregar a tela para ver os tempos; conferência autenticada das três chaves e o uso em dois aparelhos não foram feitos. Junção por nome não foi corrigida.
- Provas e orientação ao Cursor em [Zap-pendencias-cursor.md](Zap-pendencias-cursor.md). Com banco isolado, 29 de 29 testes focados e 165 de 174 no conjunto. Mesmas nove falhas da base. Chrome com respostas simuladas em quatro larguras. PostgreSQL local somente leitura com as oito combinações e três períodos. Nenhuma liberação da loja.

21/12 · Ensaio `zap-teste`, código `32f2625a`. Em **Ajustes → Lojas → A responder**, os dois prazos valem para Centro e Vila ao mesmo tempo, independentemente da loja selecionada no formulário. São minutos corridos desde a primeira mensagem sem resposta, inclusive fora do expediente. Padrão de 5 min para laranja e 10 min para vermelho no topo de ambas, com apoio também no lembrete da outra loja. Aceita minutos inteiros de 1 a 1440, apoio sempre maior que atenção. O intervalo do som é independente. A área do PC continua local. O robô pode ficar desligado. Com a separação desligada há uma lista de ativas e as resolvidas.

- Postgres do Zap, JSON de configuração do número, campos `fila_atencao_min` e `fila_apoio_min`. Salvar só os tempos atualiza apenas essas chaves. Gravações completas que as omitem mantêm os valores atuais. O botão Padrão restaura o conjunto inteiro. O estado traz tempos e contagens juntos. Outra tela recebe a mudança na atualização automática, sujeita ao cache de 20 s por processo.
- Se a conversa continua sem loja em A responder ou Resolvidas, a primeira resposta comum pede Centro ou Vila, usando `loja_painel` sem aviso automático de repasse. Cancelar preserva o texto. As duas ações de transferência respeitam aviso e nota interna. O indicador de digitação é temporário e não impede outra pessoa de responder.
- **Servidor local ativado em 21/12**. Superada a pendência de 20/12. Porta livre, início pelo lançador de ensaio. Saúde e os dois scripts 200, APIs de estado, ajustes e digitação 401 sem login. Postgres local consultado em leitura, 5/10 em ambas e nenhum envio pendente. Configurações existentes mantidas.
- Testes locais sem WhatsApp. 14 de 14 na fila. Nos cinco arquivos de testes do atendimento passaram 150 de 159, antes 144 de 153. As mesmas nove falhas em histórico, menu, desarquivamento sem escolha de loja, fiado e cadastro. O caso com escolha explícita passou. Chrome com respostas simuladas em 1366, 390 e 320 px, servidor anterior simulado em 1280 px. Ajustes de 2/6 simulados, prazos inválidos barrados, edição conjunta e repasse testados. Pendente validação com duas sessões conectadas e entrega pelo WhatsApp. Nenhuma liberação para as lojas.

20/12 · Só no ensaio (`aa75ef78` e `abc9a411`, base `e9ae0388`). «A responder» mostra Vila e Centro juntos. O tempo fica laranja aos 5 min. Aos 10 min sobe para apoio das duas. Antes disso, prioridade e lembrete da loja do PC. Sem loja continua sob os cuidados do Centro. Celular e Todas ordenam por espera. Abertura sem mensagem não cria espera. Leitura e menu automático não tiram da fila. Repasse ativo cria pendência ou mantém a espera. O início fica em `extras.fila_desde` no Postgres. Conversas anteriores usam a última entrada conhecida. O sinal de digitação dura até 12 s no servidor, sem texto nem reserva. Só aparece o nome com identificação disponível.

Na conferência de 20/12, a tela nova já era servida. A revisão automática impediu reiniciar o Django local da porta 8011. Enquanto ele usar a versão anterior, ≈ indica estimativa pela última atividade. Ainda valem o som e as transferências anteriores. Para confirmar a ativação completa após a próxima subida pelo `run_zap_teste.py`, conferir `/healthz` 200 e `/api/atendimento-whatsapp/digitacao/` sem login 401 em vez de 404. Conferir as duas lojas e a digitação em dois navegadores. Ponte e PC2 preservados.

20/12: ensaio alinhado à loja `b77b1e58`. A foto da loja já está nessa base. Ficam no ensaio a reação, a nova tentativa de gravar mensagem e o acerto da ponte quando o arquivo sumiu. A loja não recebeu esses três.

20/12 ~14:24: no ensaio, a foto não voltou depois do envio «teste» e do «Oi» das 14:21. O ensaio pediu a foto e a ponte pulou, porque já tinha baixado essa foto antes. A ponte do ensaio passou a buscar de novo quando o arquivo não está guardado. A foto voltou na prova e foi apagada outra vez. Contato com a letra. Conversa não apagada. Ponte no `554797691403`. PC2 não mexido. Loja não mudou. Eu não mandei mensagem. Falta o Renan testar de novo.

20/12 ~14:20: no ensaio, a foto passa a ser pedida também quando a loja envia, se o contato ainda não tiver arquivo. Uma por vez. Continua quando o cliente escreve. A lista não pede foto. A conferência da meia-noite não foi religada. Contato `@RenanHinnen` (`13997851403`) ficou sem foto salva e com a letra. Conversa não apagada. Ponte conectada no `554797691403` e o ensaio voltou a receber. 8011 religada. Túnel 200. PC2 não mexido. Loja não mudou. Eu não mandei mensagem. Falta o Renan enviar pelo ensaio e ver se a foto aparece.

20/12 ~14:08: no ensaio, o QR foi aberto a pedido. A sessão anterior ficou guardada na pasta do ensaio. A tela do ensaio mostra o QR e Desconectado. Ainda não foi lido. Conversa não apagada. PC2 não mexido. Loja não mudou.

20/12 ~13:23: no ensaio, a mensagem do `13997851403` não chegou. A ponte estava conectada no `554797691403` e o envio saía, mas o aviso da mensagem nova não entrou. A conversa não foi apagada. Religar a ponte do ensaio não trouxe a mensagem. A ponte do ensaio passou a repetir a gravação se o Zap local falhar e a não disparar o arquivo todo de uma vez. Receber de novo ainda depende do QR do ensaio, com o Zap pessoal. PC2 não mexido. Loja não mudou. Eu não mandei mensagem.

20/12 ~13:15: no ensaio, a ponte foi ligada de novo, só o recebimento do ensaio. Número conectado `554797691403`. Contato `@RenanHinnen` (`13997851403`) ficou com a letra, sem foto no disco. Conversa não apagada. Túnel `https://wa-teste.zapsistvale.online` respondeu. PC2 não mexido. Loja não mudou. Eu não mandei mensagem.

20/12: no ensaio, commit `942b6194`. A foto de perfil passa a ser buscada na Z-API só quando o cliente manda mensagem e ainda não há arquivo. Uma por vez. O arquivo fica guardado. A tela não mostra o link. A lista não pede foto. 8011 religada. Túnel 200. Tela abriu. Prova sem WhatsApp. Ensaio sem Z-API de teste. Naquele momento a ponte do ensaio estava desligada. PC2 não mexido. Loja não mudou. Eu não mandei mensagem.

19/12 ~16:05: no ensaio, commit `d31fbbe9`. Reação do cliente em mensagem comum grava no alvo, e reação em status aparece como Status, com a foto quando houver. 8011 e ponte do ensaio religadas. Número pessoal `554797691403`. Túnel 200. Prova local sem WhatsApp. A tela não foi conferida porque o PIN pediu o código. PC2 não mexido. Loja não mudou. Eu não mandei mensagem.

20/12: PC2 em `a59a80e1`, foto de perfil. Quando chega ou sai mensagem, o Zap busca e guarda a foto, uma por vez. A tela só mostra o arquivo local. Se o arquivo sumiu, a próxima mensagem pede de novo. A busca e a lista não pedem foto. Sem lote. Conferência da meia-noite não religada. Sem migrate. Modelo de áudio já estava no disco; não baixou de novo. Django reiniciado (`--noreload`). healthz 200. Ponte não mexida. Ficou de fora o que é só do ensaio. Rollback: `f0fbe299`.

19/12: PC2 em `ccd6a1eb`, pacote `bc056182` (citação, reação, figurinha, prévia, recibo e transcrição com os acertos até `ac7b7e97`). Ficou de fora o que é só do ensaio e a ponte. Sem migrate. Modelo de áudio já estava no disco; não baixou de novo. Django reiniciado (`--noreload`). healthz 200. Ponte não mexida. Ensaio **não** tocado. Rollback: `5c84037e`.

19/12: ensaio alinhado ao código da loja. Um ensaio só, `https://wa-teste.zapsistvale.online`, porta 8011. Produto igual a `ccd6a1eb`. Commit do ensaio `a1678683`. Login do ensaio continua o de teste; a senha não vai no Git. Ficam no ensaio só o jeito de ligar e a sessão de teste. 8011 respondeu. Login entrou. 8011 não reiniciada: o código do produto já era o da loja. PC2 não mexido. Eu não mandei mensagem.

19/12: ensaio no PcRenan, `https://wa-teste.zapsistvale.online`, porta 8011. Sessão pessoal `554797691403`, separada da loja. Em 19/12 ~13:45 a ponte do ensaio foi desligada e a fila velha travada, para não mandar mais nada. Não religar sem pedido. Não é o número da loja. A loja não mudou. Sem «pode mudar o Zap» e senha, não sobe.

19/12: um ensaio só, `https://wa-teste.zapsistvale.online`. O código da `zap-teste` junta a base da loja com citação, reação, cartão de apagar e figurinha pela Z-API. A loja ainda não manda figurinha do painel.

19/12 ~14:12: o QR sumiu porque a ponte do ensaio estava desligada. O «oi» das 14:06 para `5513997851403` foi travado de novo e não saiu. Depois a ponte do ensaio voltou. O Zap pessoal `554797691403` religou sozinho, sem QR. A 8011 não foi reiniciada.

19/12 ~14:30: no ensaio, citação do painel passa a ir no WhatsApp do cliente, o clique na citação sobe até a mensagem, e resposta a status mostra Status. 8011 e ponte do ensaio foram religadas. Número pessoal `554797691403`. Loja não mudou.

19/12 ~14:36: no ensaio, citação de foto ou figurinha mostra a prévia. Citação nova de status com imagem mostra a imagem. Resposta antiga a status continua sem a foto. 8011 e ponte do ensaio religadas. Número pessoal `554797691403`. Loja não mudou. Eu não mandei mensagem.

19/12 ~14:40: pacote do ensaio preparado, **não** enviado à loja. Commit `b1e89bce`. Sobe, se o Renan mandar com a frase e a senha: cartão de apagar, citação, reação, figurinha do painel, prévia. Transcrição fica de fora. PC2 não mudou. Falta o Renan olhar a prévia. A loja recebe pela Z-API; isso não foi conferido no ensaio.

19/12 ~14:43: no código do ensaio, o recebimento da loja passa a gravar a citação do cliente e a prévia de status. Reação continua. Conferido com aviso falso, sem mandar mensagem e sem a Z-API da loja. 8011 religada. Ponte do ensaio não foi reiniciada. Fila do «oi» continua travada. No ensaio não há Z-API de teste, então esse caminho da loja ainda não aparece na tela. PC2 não mudou. Pacote continua sem ir à loja.

19/12 ~14:51: a correção da transcrição do PR 513 entrou no ensaio. A conta das 4 conexões saiu. O ouvinte ficou só neste PC de ensaio. 8011 religada. Ponte do ensaio não reiniciada. Áudio de prova, sem WhatsApp, virou texto. PC2 não mudou. Eu não mandei mensagem.

19/12 ~15:00: o pacote do ensaio junta apagar, citação, reação, figurinha, prévia, recebimento da loja e transcrição. Pacote junto em `a8a24373`. Copiar o topo da `zap-teste`. Ainda **não** vai à loja. Sem migrate novo. O ouvinte do ensaio não se copia. Na loja, com o Zap ainda no ar: na pasta `C:\AgroWhatsApp\repo`, `.venv\Scripts\python.exe scripts\preparar_ouvinte_zap_loja.py`, até «Ouvinte da loja pronto.» Não usar `run_zap_teste.py`. Pausa curta: receptor `8791`, parar só o Django 8000, trazer o código, `collectstatic`, subir `--noreload`, healthz, Ctrl+F5. Cerca de 3 minutos se o ouvinte já estiver pronto. PC2 não mudou.

19/12 ~15:00: o pacote `a8b0a8a1` ainda não vai à loja. No ensaio entraram os dois acertos do texto do áudio: a conversa aberta não recarrega quando o texto fica pronto, e a tela busca o texto sem remontar. 8011 religada. Ponte do ensaio não reiniciada. PC2 não mudou. Eu não mandei mensagem.

19/12 ~15:10: Renan viu o texto do áudio no ensaio e disse que parece normal. Entrou o acerto do giro ao trocar ou reabrir a conversa. 8011 religada. Ponte do ensaio não reiniciada. PC2 não mudou. Eu não mandei mensagem. Ainda **não** vai à loja.

19/12 ~15:15: pacote do ensaio junto de novo, com a transcrição e os últimos acertos. Ainda **não** vai à loja. Sobe depois, se ele mandar: apagar, citação, reação, figurinha, prévia, recebimento da loja, transcrição. Fica de fora: `run_zap_teste.py`, sessão e pasta do ensaio, ouvinte só deste PC. Sem migrate novo. 8011 já estava com o código. PC2 não mudou.

19/12 ~15:35: o pacote `e00ab421` não vai à loja. No ensaio entraram os acertos da transcrição até `ac7b7e97`. 8011 religada. Ponte do ensaio não reiniciada. PC2 não mudou. Eu não mandei mensagem. Ainda **não** vai à loja.

19/12 ~14:15: o ensaio mandava mensagem e não recebia. A reação pelo Zap do ensaio não foi testada, porque a mensagem não chegou. A reação do celular do cliente não apareceu no ensaio. A sessão velha do ensaio foi guardada. A página voltou a mostrar o QR. Receber só depois do Renan ler o QR com o Zap pessoal. Não é o número da loja.

19/12: no ensaio, o X da mensagem enviada pergunta no cartão do Zap. A 8011 foi religada só no ensaio para a página pedir o código novo. Ponte do ensaio continua desligada e a fila continua travada. Na loja, o apagar ainda espera a ponte antiga; a loja envia pela Z-API. O ensaio já manda esse apagar para a Z-API quando a loja estiver nesse modo. A loja não mudou.

19/12 ~14:00: no PcRenan não existe Z-API de teste separada e viva. A da loja não foi usada. Sem essa Z-API de teste o ensaio não tem o mesmo caminho da loja, e citação e reação da loja não dá para conferir aí.

18/12 noite: PC2 em `797ff5e0` (PR #510 · tag `pronto-loja-zap-espera-badge-bip-v27.26.86` · **v27.26.86**). Badge Esperando + Loja + som Sans 5 min · marcar não lida. Fast-forward de `7d0eafe6`. Sem migrate. Django reiniciado (`--noreload`). healthz 200. Ponte Z-API (sem Baileys). Ensaio **não** tocado.

18/12 tarde: PC2 em `3d58d312` (release `zap-loja-release-20261218b`). PIN edge Bugbot · Digite/áudio após PIN · timeout/cancelar · celular. Fast-forward de `91e81109`. Sem migrate. Ponte `iniciar.bat` (pid 13784). healthz ok. TTL loja ~45s.

18/12: PC2 passou por `75763e89` / docs `91e81109` (release `zap-loja-release-20261218`). Quem à esquerda do Off · Digite limpo · PIN retoma · Enter/Shift+Enter.

17/12: PC2 em `52bc3e2f` (release `zap-loja-release-20261217`). Joaninha grava no banco `loja`; figurinha/vídeo/gaveta do pacote. Fast-forward de `0952d883`. Sem migrate. Ponte `iniciar.bat`. Z-API ativa. Tempo parado ~2,5 min.

## O que é

O Zap da loja **não roda no Render**. Roda neste computador: **PC2-Centro** (Windows). As lojas abrem `https://zap.zapsistvale.online`.

O site da loja (Agro Consulta / Sistvale / branch `producao`) **não** é este Zap. Não subir nada na loja sem frase explícita + senha na mesma mensagem.

03/12: no Bot, Centro e Vila têm horário, aviso de fora, ausência e textos de atendimento separados. Sem salvar diferente, as duas usam o que já estava no número. Evolution e Baileys não foram religadas nesta mudança.

30/11: o Zap da loja fala pela Evolution (`loja-centro`, porta 8080, número 5513997673389). Se a sessão cai, o meio da tela do atendimento mostra o QR grande, sem abrir conversa e sem pasta. A página pede outro QR sozinha quando o anterior vence. Com a sessão aberta, o QR some e fica o número.

## Onde está

| Coisa | Lugar |
| --- | --- |
| Programa | `C:\AgroWhatsApp\repo` |
| Banco (conversas) | Postgres 17, banco `agro_wa` |
| Áudios e fotos | `C:\AgroWhatsApp\Dados\media` |
| Sessão do celular conectado | `whatsapp_atendimento\auth` |
| Configuração | `.env.wa-servidor` (não vai pro Git) |
| Cópia de segurança | OneDrive `Zap-copia` — **tudo**: conversas, áudios, fotos, código, senhas, sessão e túnel |
| Código no GitHub | branch `whatsapp` (não é `producao`) |
| Roteiro (regras) | `Zap.md` |

## Liga sozinho

No login do Windows sobe o Django (porta 8000) e a ponte. A tarefa `AgroZapTunel` espera o Zap responder e só então reinicia o túnel. Sem isso, depois de reiniciar o endereço dá erro 503.

O Cursor remoto deste PC também sobe sozinho, na pasta `C:\AgroWhatsApp\repo`.

Quando a ponte volta (sem QR), ela grava o que chegou no tempo caída: no máximo 7 dias, ou 6 horas se o PC reiniciou sem anotar a queda, até 800 mensagens nos 3 minutos seguintes. O robô não responde essas. O WhatsApp não devolve conversa antiga inteira; o que ele não mandar na volta não aparece.

## PIN e clientes

O código que lê PIN, nome de quem respondeu, cliente, fiado, vale e cashback **continua**. Conversas ficam no `agro_wa`. A segunda conexão `loja` (`AGRO_LOJA_DATABASE_URL`, router `config.loja_leitura`) está no programa e **não migra** a loja. Em 12/11 **ligada**: a senha ficou só no `.env.wa-servidor` deste PC (endereço externo do banco da loja). Conferido: 12 PINs e 2326 clientes. Em qualquer computador: sem PIN fresco o Zap **não deixa atender** e abre o teclado. O PIN vale **45 segundos** como no PDV e renova a cada mensagem. Abrir pelo botão do PDV já no PIN daquele computador só funciona quando a **loja** tiver esta atualização e a mesma chave `AGRO_WA_PIN_HANDOFF_KEY` (não vai no Git). Até lá, o Zap pede o PIN. O Zap antigo no Render é o serviço **agro-consulta-wa** (Renan suspendeu). A loja **Sistvale - Produção** continua no ar.

Relatos enviados pelo botão 🐞 (`BugReportAgro`) seguem para o banco `loja` quando `AGRO_LOJA_DATABASE_URL` estiver configurado. Assim, **Gestão → Bugs Reportados** consulta os mesmos relatos. A tabela já existe na loja desde `produtos.0074`; não é migrada por este PC. Se a sessão autenticada pertence ao banco local do Zap, o relato mantém o nome informado, mas não grava vínculo de usuário entre bancos.

## Login da tela

- `renan` — o de sempre
- `agromais` — da loja, criado em 12/11 (senha no CHECKPOINT do `banana.md`)

Os dois entram em `/entrar/`.

## O que o Git guarda e o que não guarda

O Git guarda o **programa**. A cópia completa para trocar de PC fica no OneDrive, pasta `Zap-copia` (tarefa `AgroZapCopia`, todo dia 21h). Lá entram conversas, áudios, fotos, código, senhas, sessão do celular e túnel. O `LEIA-ME.txt` dessa pasta diz o que é cada parte.

Não colocar essa cópia dentro do Git.

## Arquivar entre aparelhos

Filtros da lista (Ativas, Resolvidas, relógio, Marcar) ficam na **mesma linha**. No PC, o pill **Off/número** fica no layout da loja (absolute no topo da coluna). O chip **Quem** fica na mesma faixa, **à esquerda** do Off, sem mudar o Off. Fora do Digite e fora de Anteriores. No celular, Quem fica na barra Digite. Enter envia; Shift+Enter pula linha; depois do PIN a mensagem sai sozinha. **18/12 ensaio OK** (Enter · PIN auto · Quem): PR **#505** / `75d6b797` — sobe na loja só com «pode mudar o Zap» + senha. No SistApp o botão Zap abre `https://zap.zapsistvale.online` (o Zap deste PC). Não passa pela tela de entrar da Gestão.

Os PINs conhecidos ficam neste PC para abrir rápido. Se o PIN não está na lista, o Zap pergunta na hora para a loja. A lista sozinha não recusa ninguém. A loja é relida uma vez por dia.

A busca mostra a foto quando o arquivo já está guardado. A busca e a lista não pedem foto. A foto entra quando chega ou sai mensagem, uma por vez. Se o arquivo sumiu, a próxima mensagem pede de novo. Cadastro sem conversa continua só com a letra.

Marcar várias: a barra fica na coluna da lista, escura, e a conversa marcada fica verde-escuro (o texto continua legível).

Na lista, última mensagem **enviada** mostra o tracinho (um = foi, dois = lida). Resposta pelo celular ou pelo Zap **zera** o número verde. Conversa antiga só ganha o tracinho na próxima mensagem.

Arquivar no celular e no WhatsApp Web **não entra** no nosso Zap, e o contrário também não. Encerrado em 15/11/2026. Não tentar de novo com a loja no ar.

O que já foi feito, e não adiantou:

- 12/11: o Zap marcou Resolvidas e o log mostrou o aviso. A conversa continuou na lista do celular e do WhatsApp Web.
- 15/11, no Zap Teste, com o celular pessoal: mandou o arquivamento com a mensagem de verdade da conversa da loja. O celular não moveu.
- Puxar a lista de arquivados do celular encheu o banco. Os dois Zaps ficaram off. O teste mostrou erro de banco e o link deu 502.
- Ligar o teste na mesma lista da loja fez a loja pedir QR, mesmo com a mensagem ainda saindo.

O que fica: Resolvidas só dentro do nosso Zap. Não aplica o jeito da Meta. Não religar o Zap Teste enquanto a loja estiver usando.

## Git

O Zap usa **uma** branch: `whatsapp`. Não abrir branch com nome estranho (`cursor/...`). `teste` e `producao` são da loja — não misturar.

## Windows deste PC (energia / desligar)

Aplicado **15/11/2026** no **PC2-Centro** (não é código do Zap; fica no Windows):

- Tela de bloqueio / login: **sem** botão Desligar (`ShutdownWithoutLogon = 0`).
- Botão físico do gabinete: toque curto = **nada** (em todos os planos de energia). Segurar vários segundos ainda desliga na força (hardware).
- Bloqueio da tela **continua** ligado (não desativamos).

## Barra lateral (loja · 07/12/2026)

No Zap da loja: atalhos Conversas / Ajustes / Reportar no topo da faixa verde; cards Centro/Vila com Respondidos, Vendas Fechadas e fila; modo completo e compacto, com Ver detalhes / Ocultar detalhes. Botão Voltar/Conversas na aba de Ajustes. Sem painel separado.

## Conversão venda (loja · 07/12/2026)

O programa casa o telefone da venda com a conversa e grava vendeu ou fora. Sem tela de %. A loja ainda não avisa o cliente sozinha.

| Peça | Onde |
| --- | --- |
| Telefone BR (55/DDD/9) + comparar | `produtos/atendimento_whatsapp_conversao.py` |
| Registro `vendeu` / `fora_da_metrica` | tabela `WhatsAppConversaoVendaAgro` |
| Gancho fechado na loja | `POST /api/atendimento-whatsapp/ensaio/aviso-venda/` responde 404 |

## Aviso fora do horário (loja · 07/12/2026)

Centro e Vila têm texto editável, variáveis da grade (`{horarioatual}`, `{horariodiaseguinte}`, dias da semana) e feriados do ano corrente. Em dezembro entra o ano seguinte. O horário que cada loja já tinha salvo continua valendo até alguém salvar de novo.

13/12: se o cliente escolhe a loja e ela está fechada, sai só o aviso de fechada. O «Certo, como podes ajudar» fica para quando a loja está aberta.

## Menu de botões (loja · 12/12/2026)

O menu de loja sai com os botões Centro e Vila Elias. Em Ajustes, o campo Texto dos botões é a frase que vai junto. Vazio usa o texto de hoje. Se a Z-API recusar, o cliente recebe o texto de 1 e 2. Horário, feriado e a barra lateral continuam.

Mensagem nova grava o dia e a hora de envio que vêm no aviso da Z-API. O despejo da manhã de 12/12 ficou com a hora da chegada; não foi regravado.

## Saudação e áudio (loja · 14/12/2026)

Quem ainda não escolheu a loja recebe só o menu. Quem já tem loja recebe só a saudação. As duas não saem juntas.

Em Ajustes → Recursos, «Áudio → texto» continua desligado. 15/12: a transcrição que cede entrou na loja. A mensagem grava na hora. Um áudio por vez, no processador, em português, sem segurar a tela nem o banco. Se o banco está no teto ou ocupado, desiste e mostra «Não deu pra transcrever. Tenta de novo mais tarde.». Áudio sem texto ganha o botão Transcrever. Desligar no meio para. Não ligar até o Renan virar o interruptor.

19/12: depois dessa correção a transcrição parou. Ela recusava começar se o banco já tinha 4 conexões. O Zap em uso passa disso, então nenhum áudio virava texto. No ensaio, a conta das 4 saiu. Continua um áudio por vez, sem segurar o banco enquanto ouve. A loja não mudou. O passo do ouvinte da loja está na nota de 19/12 ~15:00. Não usar o jeito de ligar o ensaio.

## Cuidado

- Dois processos da ponte ao mesmo tempo derrubam o envio (conflito 440).
- 29/11: a tela caiu com o número ainda conectado. Várias tarefas travavam a mesma conversa e o Postgres (teto 100) encheu; a ponte recebia 500. Memória sobrava. Bad MAC no log é mensagem que não abre, não derruba o Zap. O banco agora solta trava parada em 20s e espera de trava em 4s. Django sobe sem o recarregador duplicado.
- Túnel no ar com o Django desligado = 503. Religar o túnel **depois** do healthz.
- Mudança no programa deste PC a loja vê na hora, porque o endereço aponta para cá. Commit no Git, sozinho, não muda o que está ligado.
- Enquanto as lojas testam: não aplicar mudança no Zap ligado sem o Renan escrever, na mesma mensagem, que pode mudar o Zap e a senha. Ver a primeira parte do `Zap.md`.
- 29/11, fim da tarde: a ponte da loja não chama mais getPNForLID/getLIDForPN ao receber. Se a sessão não abre mensagem («future» / Bad MAC) várias vezes em 3 min, a tela deixa de ficar verde. Não pede QR sozinha. A pasta `auth` não foi apagada.
- 30/11 ~08:51: tela verde, número 5513997673389, filas em 0, última mensagem recebida 29/11 12:19 e enviada 16:24. A ponte está ligada (uma só, desde 29/11 18:34) e o Django responde, mas a chave não abre mensagem («mais de 2000 no futuro»). Sem QR o recebimento não volta. A sessão não foi apagada e o QR não foi pedido.
- 30/11: o texto «Over 2000 messages into the future» (e «into the future» / «over N») passa a contar como sessão cega e tira o verde, sem abrir QR. A ponte que já está no ar não recarrega sozinha.
- 30/11 ~08:57: sessão antiga copiada em `C:\AgroWhatsApp\Dados\auth-antes-qr-20261130-085729`. A ponte foi reiniciada no código `2b9462d6` (uma só) e a tela ficou no QR.
- 30/11 ~09:09: o QR foi lido (número 5513997673389). A faixa «não abre as mensagens» era o replay da chave velha, não a sessão nova. A faixa foi solta. A sessão nova ficou. Uma ponte só.
- 30/11 ~09:20: sessão cega de novo. O Zap só enviou (09:05–09:06: «isso», áudio, «bom dia»). Nada entrou no banco desde 29/11 12:19. Áudios 09:13–16 do celular não viraram entrada. Ponte única desde 09:09, número ligado. O log agora é Bad MAC (não abre a mensagem). O «2000 no futuro» ficou no log de antes do QR. Django teve trava no banco (presença/lids 500) e seguiu no ar. Auth do número intacta. Sem reinício nesta leitura.
- 30/11 ~11:30: Evolution API 2.3.7 ao lado. Pasta `C:\AgroWhatsApp\evolution-api`. Endereço `http://127.0.0.1:8080`. Banco próprio `evolution_db`. Instância `loja-centro`.
- 30/11 ~11:44: o painel (Django 8000) recebe pelo webhook `http://127.0.0.1:8000/api/atendimento-whatsapp/evolution/` e a resposta sai pela Evolution `loja-centro`. Número 5513997673389. A chave fica só no `.env.wa-servidor`. A ponte Baileys continuou no ar, em QR. O Django foi religado para carregar isso; a Evolution não foi derrubada.
- 30/11 ~12:21: a tela usa o estado da Evolution. Aberta: mostra o número, sem QR. Caída: desconectado e o QR na própria tela (renova ao atualizar a tela). Sessão ainda válida: religa sem QR. Ao voltar, grava só as mensagens que a Evolution já tem no banco dela (não pede conversa antiga ao WhatsApp). O robô não responde esse atraso.
- 03/12: a loja fala pela Z-API Omni (canal «loja», número 5513997673389). O Django da porta 8000 recebe em `/api/atendimento-whatsapp/zapi/` e a resposta de texto sai pela Z-API. A Evolution e a ponte Baileys não foram religadas. A tela mostra o número enquanto a Z-API está ligada e esconde o QR. Se o status vier desconectado, o QR da Z-API aparece no meio da tela, grande, e a tela pede de novo sozinha. A sessão não é derrubada para testar. A chave fica só no `.env.wa-servidor`. O primeiro «oi» chegou no webhook e não gravou porque o canal no PC ainda era o antigo. O canal novo ficou só no `.env`. O envio do painel para o número da agenda volta com «Phone number does not exist» quando o destino vai sem `@lid`. A conversa já guarda o identificador completo; o envio tem que mandar esse texto inteiro em `/channels/…/send-text`. O visto só sobe quando a Z-API confirma a entrega. Parte do webhook chega compactada: texto e áudio vinham nesse pacote e o painel descartava. Áudio vem em anexo com endereço do arquivo; o painel baixa e guarda para tocar.
- 05/12: áudio de saída da loja passa no conversor (ffmpeg do programa) e sai como nota de voz ogg/opus. Django 8000 foi religado uma vez para carregar isso. Evolution e Baileys não foram religadas. Nenhum áudio foi enviado para cliente.
