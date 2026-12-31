# Zap — documentação (PC2)

Detalhe do Zap. A leitura de todo chat é o **`Zap.md`** (roteiro). Este arquivo inteiro só quando o roteiro mandar.

Vale no Cursor da nuvem e no Cursor instalado. Renan chama o detalhe com `@Zap-documentacao`. Ao fechar o assunto, atualizar este arquivo sem perguntar se mudou algo que precisa continuar valendo.

Atualizado **31/12/2026**.

31/12: conversas apagadas às 14:56:40 voltaram no `agro_wa`. Ficaram 334 conversas e 11.150 mensagens. As 5 conversas nascidas depois do apagão (392, 393, 394, 396 e 397) continuam, com as mensagens novas. Cinco conversas antigas do mesmo cliente foram juntadas nessas novas, sem apagar a nova.

31/12: reação de grupo no `f612a34e`. Vieram só os 3 arquivos Python do commit `4b4b7ae9` (base `8d370493`): `atendimento_whatsapp_util.py`, `views_atendimento_whatsapp.py` e `tests_atendimento_whatsapp.py`. Reação de grupo não vira status. Sem migrate. Django reiniciado (`--noreload`) no `agro_wa`. healthz 200. Tela de entrar abre. Conversas continuam. Ponte não mexida.

21/12: PC2 em `8d370493`, correção do ensaio `030700bf`. A nota da passagem aparece dentro da conversa, no momento da passagem. A prévia da lista mostra a última mensagem. Só os 5 arquivos desse pacote. Sem migrate. Django reiniciado (`--noreload`) no `agro_wa`. healthz 200. Tela de entrar abre. Ponte não mexida. Ensaio do PC Renan não mexido. Rollback: `c228bcdc`.

21/12: PC2 em `1d6cb81e`, código do ensaio `90de8de5`. Subiu fila A responder, horários do expediente, som só no aviso, junção sem nome parecido, conversa só conta respondida depois do envio, e texto igual depois de resolver reabre. Sem migrate. Django reiniciado (`--noreload`) no `agro_wa`. healthz 200. Login da tela continuou. Ponte não mexida. Ensaio do PC Renan não mexido. Ficou de fora o lançador do ensaio e o `index.js` da ponte. Rollback: `c787acbe`.

20/12: PC2 em `a59a80e1`, foto de perfil. Quando chega ou sai mensagem, o Zap busca e guarda a foto, uma por vez. A tela só mostra o arquivo local. Se o arquivo sumiu, a próxima mensagem pede de novo. A busca e a lista não pedem foto. Sem lote. Conferência da meia-noite não religada. Sem migrate. Modelo de áudio já estava no disco; não baixou de novo. Django reiniciado (`--noreload`). healthz 200. Ponte não mexida. Ficou de fora o que é só do ensaio. Rollback: `f0fbe299`.

20/12, 15:26: busca só dos contatos sem foto guardada. 91 fotos novas, uma por vez, com pausa. 60 o Zap não tinha foto. Login continuou no ar. Django ficou no `agro_wa`. Banco não trocado. Meia-noite não religada.

19/12: PC2 em `ccd6a1eb`, pacote `bc056182` (citação, reação, figurinha, prévia, recibo e transcrição com os acertos até `ac7b7e97`). Ficou de fora o que é só do ensaio e a ponte. Sem migrate. Modelo de áudio já estava no disco; não baixou de novo. Django reiniciado (`--noreload`). healthz 200. Ponte não mexida. Ensaio **não** tocado. Rollback: `5c84037e`.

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
- `gmagromais` — da loja, criado em 12/11

Os dois entram em `/entrar/`.

20/12: depois da foto, o Django da loja ficou um tempo no arquivo temporário `zap-foto-sync.sqlite3`, sem usuário. O entrar recusava. Às 15:19 voltou ao `agro_wa`. O login da loja é esse banco, não o arquivo temporário.

## O que o Git guarda e o que não guarda

O Git guarda o **programa**. A cópia completa para trocar de PC fica no OneDrive, pasta `Zap-copia` (tarefa `AgroZapCopia`, todo dia 21h). Lá entram conversas, áudios, fotos, código, senhas, sessão do celular e túnel. O `LEIA-ME.txt` dessa pasta diz o que é cada parte.

Não colocar essa cópia dentro do Git.

## Arquivar entre aparelhos

Filtros da lista (Ativas, Resolvidas, relógio, Marcar) ficam na **mesma linha**. No PC, o pill **Off/número** fica no layout da loja (absolute no topo da coluna). O chip **Quem** fica na mesma faixa, **à esquerda** do Off, sem mudar o Off. Fora do Digite e fora de Anteriores. No celular, Quem fica na barra Digite. Enter envia; Shift+Enter pula linha; depois do PIN a mensagem sai sozinha. **18/12 ensaio OK** (Enter · PIN auto · Quem): PR **#505** / `75d6b797` — sobe na loja só com «pode mudar o Zap» + senha. No SistApp o botão Zap abre `https://zap.zapsistvale.online` (o Zap deste PC). Não passa pela tela de entrar da Gestão.

Os PINs conhecidos ficam neste PC para abrir rápido. Se o PIN não está na lista, o Zap pergunta na hora para a loja. A lista sozinha não recusa ninguém. A loja é relida uma vez por dia.

A busca mostra a foto quando o arquivo já está guardado. A busca e a lista não pedem foto. A foto entra quando chega ou sai mensagem, uma por vez. Se o arquivo sumiu, a próxima mensagem pede de novo. Cadastro sem conversa continua só com a letra. Em 20/12 às 15:26 foram buscadas as fotos que ainda faltavam, uma por vez. Quem o Zap não tinha foto continua na letra.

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
