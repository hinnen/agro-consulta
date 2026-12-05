# Zap — documentação (PC2)

Detalhe do Zap. A leitura de todo chat é o **`Zap.md`** (roteiro). Este arquivo inteiro só quando o roteiro mandar.

Vale no Cursor da nuvem e no Cursor instalado. Renan chama o detalhe com `@Zap-documentacao`. Ao fechar o assunto, atualizar este arquivo sem perguntar se mudou algo que precisa continuar valendo.

Atualizado **15/11/2026**.

## O que é

O Zap da loja **não roda no Render**. Roda neste computador: **PC2-Centro** (Windows). As lojas abrem `https://zap.zapsistvale.online`.

O site da loja (Agro Consulta / Sistvale / branch `producao`) **não** é este Zap. Não subir nada na loja sem frase explícita + senha na mesma mensagem.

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

## Login da tela

- `renan` — o de sempre
- `agromais` — da loja, criado em 12/11 (senha no CHECKPOINT do `banana.md`)

Os dois entram em `/entrar/`.

## O que o Git guarda e o que não guarda

O Git guarda o **programa**. A cópia completa para trocar de PC fica no OneDrive, pasta `Zap-copia` (tarefa `AgroZapCopia`, todo dia 21h). Lá entram conversas, áudios, fotos, código, senhas, sessão do celular e túnel. O `LEIA-ME.txt` dessa pasta diz o que é cada parte.

Não colocar essa cópia dentro do Git.

## Arquivar entre aparelhos

Filtros da lista (Ativas, Resolvidas, relógio, Marcar) ficam na **mesma linha**. O PIN fica no topo da coluna, ao lado do número, largo o bastante para o nome inteiro numa linha. No SistApp o botão Zap abre `https://zap.zapsistvale.online` (o Zap deste PC). Não passa pela tela de entrar da Gestão.

Os PINs conhecidos ficam neste PC para abrir rápido. Se o PIN não está na lista, o Zap pergunta na hora para a loja. A lista sozinha não recusa ninguém. A loja é relida uma vez por dia.

A busca mostra a foto quando a conversa já tem. Se a conversa existe e a foto ainda não chegou, pede no máximo 3 por vez. Cadastro sem conversa continua só com a letra.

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

## Barra lateral (ensaio · 05/12/2026)

Desktop do ensaio: atalhos Conversas / Ajustes / Reportar no topo da faixa verde; cards Centro/Vila com Respondidos, Vendas Fechadas, fila; modo completo e compacto + «Ver detalhes»/«Ocultar detalhes». Sem botão Painel na lateral. Joaninha flutuante some no Zap (fica o atalho). Capturas em AgentStores `media/barra-lateral/`.

## Conversão venda (ensaio · 05/12/2026)

Só no ensaio (`AGRO_WA_TESTE=1`), pasta `E:\projetos\GitHub\agro-consulta`, branch `zap-teste`, porta `8011`. Sem tela de %. A loja ainda **não** avisa venda de verdade.

| Peça | Onde |
| --- | --- |
| Telefone BR (55/DDD/9) + comparar | `produtos/atendimento_whatsapp_conversao.py` |
| Registro `vendeu` / `fora_da_metrica` | tabela `WhatsAppConversaoVendaAgro` |
| Aviso simulado | `POST /api/atendimento-whatsapp/ensaio/aviso-venda/` |
| Lista JSON | `GET /api/atendimento-whatsapp/ensaio/conversoes/` |

Fora do ensaio esses URLs respondem 404. Status no quadro: **só no ensaio** (smoke POST/GET OK em 05/12/2026).

## Cuidado

- Dois processos da ponte ao mesmo tempo derrubam o envio (conflito 440).
- 29/11: a tela caiu com o número ainda conectado. Várias tarefas travavam a mesma conversa e o Postgres (teto 100) encheu; a ponte recebia 500. Memória sobrava. Bad MAC no log é mensagem que não abre, não derruba o Zap. O banco agora solta trava parada em 20s e espera de trava em 4s. Django sobe sem o recarregador duplicado.
- Túnel no ar com o Django desligado = 503. Religar o túnel **depois** do healthz.
- Mudança no programa deste PC a loja vê na hora, porque o endereço aponta para cá. Commit no Git, sozinho, não muda o que está ligado.
- Enquanto as lojas testam: não aplicar mudança no Zap ligado sem o Renan escrever, na mesma mensagem, que pode mudar o Zap e a senha. Ver a primeira parte do `Zap.md`.
- 29/11, fim da tarde: a ponte da loja não chama mais getPNForLID/getLIDForPN ao receber. Se a sessão não abre mensagem («future» / Bad MAC) várias vezes em 3 min, a tela deixa de ficar verde. Não pede QR sozinha. A pasta `auth` não foi apagada. No ensaio: antes de escanear, `whatsapp_atendimento\preparar-qr.ps1` (só copia a auth).
- 30/11 ~08:51: tela verde, número 5513997673389, filas em 0, última mensagem recebida 29/11 12:19 e enviada 16:24. A ponte está ligada (uma só, desde 29/11 18:34) e o Django responde, mas a chave não abre mensagem («mais de 2000 no futuro»). Sem QR o recebimento não volta. A sessão não foi apagada e o QR não foi pedido.
- 30/11: o texto «Over 2000 messages into the future» (e «into the future» / «over N») passa a contar como sessão cega e tira o verde, sem abrir QR. A ponte que já está no ar não recarrega sozinha.
