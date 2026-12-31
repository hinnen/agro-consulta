# BANANA ROTEIRO — ler isto **antes** do `banana.md`

**🟡 Só no teste · Catálogo telefone e entrega** — DDD 13, lembrar neste aparelho, sugestões do Centro com botão Escolher, GPS opcional em tela separada entre WhatsApp e endereço e conferência no caixa. Migração 0173. Revisão 31/12: CEP da ficha preservado ao atualizar cadastro. [Guia e telas](docs/rascunho-catalogo/README.md). Provar no PC Renan. Visual restante ACT-107 separado. Não é loja.

**✅ NO AR (30/12 · v27.26.344 · PDV Enviar Zap):** loja em `41882c14`, Live às 10:51:28 (São Paulo), deploy `dep-dcqgo8ss728c73ab6nj0`. Volta `f442d046` não usada. Ver CHECKPOINT.

**✅ NO AR (29/12 · v27.26.343 · fiado do PDV mais rápido):** loja em `83027907`, Live às 21:26:20 (São Paulo), deploy `dep-dcq4uu6c6qcc73f1gfig`. Volta `bb1f77ff` não usada. Ver CHECKPOINT.

**✅ NO AR (29/12 · v27.26.339 · inativo, busca, digitação e vitrine):** loja em `bcebf0a5`, Render Live às 14:39:07 (São Paulo), deploy `dep-dcpv02jbc2fs73ag2ehg`. Sem migração nova («No migrations to apply»). `/healthz` 200, PDV v27.26.339, catálogo com preço e foto. Volta `2d974c65` (árvore de `2eb45c72`) pronta, não usada. Ver CHECKPOINT.

**✅ NO AR (29/12 · v27.26.341 · busca sem piscar e saldo na chave do cadastro):** loja em `74fc9a70`, Live às 16:36:58 (São Paulo), deploy `dep-dcq0n861egvs73bei8t0`, sem migração. Volta `e5357016`, kit em `internal/corte-loja-2912-piscada/`. Junção do saldo dobrado de 18 produtos **não rodada na loja**: depende do Renan. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · marca do Delivery com PIN):** qualquer operador ativo com PIN pode juntar ou corrigir marca. A trava de marca está ligada no teste. Compra por valor continua desligada. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · visual do Delivery aprovado pelo Renan às 12:03):** lista, página do produto e carrinho seguem o `Delivery.html`. O fundo laranja da lista começa no topo. Não mudar esse visual sem pedido dele. Compra por valor continua escondida. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · PDV palavra-chave e gm37):** o caixa acha pela palavra-chave sem nova ida ao servidor. «gm37» acha a família GM0037, sem outro GM e sem barras. O pacote `35ea2a4c` não muda. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · inativo fora das telas):** produto inativo some da busca comum. Só a Gestão com «Somente ativos» desmarcado continua mostrando. Código de inativo avisa para reativar, sem listar. O pacote `35ea2a4c` não muda. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · ficha do Delivery V2):** cartão com marca, linha, dois sabores, segmento e proteína. Granel por peso. Compra por valor continua desligada. A correção de marca passou a pedir PIN de operador ativo. Migração **0172** só cria tabela. Salvar na Gestão não apaga mais a nutrição. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟡 SÓ NO TESTE (29/12 · trava do banco da loja):** fora do Render o sistema recusa abrir o banco da loja. O pacote `35ea2a4c` não muda. Loja continua **v27.26.335**. Ver CHECKPOINT.

**🟢 PRONTO PARA ENVIO (29/12 · Delivery GM0110 + busca sem travar):** corte `35ea2a4c` em cima da loja `2eb45c72`, **v27.26.336**. Volta `db10b2ae`. Envio: `bash scripts/cutover_loja_2912_gm0110_busca.sh Conferir` e, só com frase e senha, `Enviar`. Dispenser impressão ficou de fora. Loja continua **v27.26.335**. Ver CHECKLIST ÚNICO.

**✅ NO AR (28/12 · v27.26.335 · cadastro):** loja em `2eb45c72`, Render Live às 07:46:58 BRT. Subiu o salvar sem ler foto, o Delivery pelo ID ERP e a saída da tela antiga (`/produtos/gestao/` cai na Gestão de Produtos). Sem migrate. Sem troca de ID. `/healthz` 200 e PDV v27.26.335 conferidos. Volta `53a31b67` (v27.26.333) só neste PC, não usada. Ver CHECKLIST ÚNICO.

**Revisão (26/12):** Gestão de Produtos e Lista do Delivery abriram e salvaram no PC local, sem travar. Busca pelo número ERP também lista outros produtos. Sem correção. Loja não mudou. Ver CHECKPOINT.

**✅ Live (23/12 às 11:38:48, São Paulo · v27.26.332 · FOTO-ID-ERP):** `feaabd7d523a6b942d4087e33c14cd8fbf4af241` · Render `dep-dcltpg2jnfac73et280g`. `/healthz` 200, PDV v27.26.332; detalhe, busca e miniatura do GM0110-10 confirmados por GET. Sem gravar foto na loja; sem migração nova. Ver CHECKPOINT.

**✅ Live (23/12 às 11:21:41, São Paulo · v27.26.329 · FOTO-CAD-CONFIRMA + DELIVERY-PESO-ORDEM):** `e873ff13b4e9d932eb89d8f35f7c915a84f41c1c` · Render `dep-dclthgjncjis73bhdcsg`. `/healthz` 200, PDV v27.26.329 e API da vitrine com um card Luckcat: Granel antes de 10kg. Sem migração nova. Smokes e volta no CHECKPOINT.

**✅ Live (25/12 às 15:39:32, São Paulo · v27.26.333 · ETQ-VIEWS-SPLIT):** `67e96cc1f070945420c59313214ccbb6badc6566` · Render `dep-dcnbgae1egvs73a9gsi0`. `/healthz` 200, PDV v27.26.333. Sem migrate. Volta: `feaabd7d`. Ver CHECKPOINT.

**Lote interrompido (22/12 · NFC-e 65):** Renan vai terminar manualmente. Loja **v27.26.325** (`7d9c238d`), `0171` aplicada. Zero tentativas administrativas; sem manifesto, piloto ou lote. Ver CHECKPOINT.

**No ar (22/12 · v27.26.320 · cupom 65):** corte `003a7643` sobre `a9943604` (volta), Render `dep-dclbph59fdbs73f3qp90` Live 15:09:58 (São Paulo). Sem migração aplicada. Renan confirmou às **15:16 (São Paulo)** que a emissão real voltou; reemissão só simulada. Sem homologação; NF-e 55 e dispenser fora do corte. Ver CHECKPOINT.

**Pronto p/ produção (21/12 · v27.26.318):** dispenser — 1 A6 + 4 A6 (1ª já completa) + 2 A5. Sem migrate. Loja continua **v27.26.315**. Ver CHECKLIST ÚNICO.

**Só no teste (21/12 · v27.26.317):** dispenser — 4 A6 espera fotos e logos antes do Windows. Sem migrate. Loja continua **v27.26.315**. Ver CHECKPOINT.

**Só no teste (21/12 · v27.26.316):** dispenser — Imprimir da janela 4 A6 e 2 A5 abre o Windows. Sem migrate. Loja continua **v27.26.315**. Ver CHECKPOINT.

**No ar (21/12l · v27.26.315):** dispenser — logo transparente continua PNG ao salvar (sem quadrado branco). Corte `a9943604` sobre `18c513e6`. Render `dep-dcknuo68bjmc73f3da10` Live **16:36 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.315**. Volta `18c513e6`. Ver CHECKPOINT.

**No ar (21/12k · v27.26.314):** dispenser — fundo e moldura por folha, grava no Postgres ao salvar, tela pinta a cor da folha aberta. Corte `18c513e6` sobre `41dcbd09`. Render `dep-dckni7142hec73dc0lk0` Live **16:09 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.314**. Volta `41dcbd09`. Ver CHECKPOINT.

**No ar (21/12j · v27.26.313):** dispenser — mudar fundo/moldura pinta só a folha aberta. Corte `41dcbd09` sobre `5d22e2cc`. Render `dep-dckmo9p42hec73dafdn0` Live **15:13 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.313**. Volta `5d22e2cc`. Ver CHECKPOINT.

**No ar (21/12i · v27.26.312):** dispenser fundo/moldura na folha + relatórios somam granel e pacote no saco. Corte `5d22e2cc` sobre `8ca41f84`. Render `dep-dckmck0473hc73e0lrag` Live **14:49 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.312**. Volta `8ca41f84`. Ver CHECKPOINT.

**No ar (21/12f · v27.26.307):** dispenser — pet em PNG no save + clique da Pronta troca o ingrediente. Corte `8ca41f84` sobre `1655c3c1`. Render `dep-dckl2rks728c73d51iag` Live **13:19 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.307**. Volta `1655c3c1`. Ver CHECKPOINT.

**No ar (21/12e · v27.26.306):** dispenser — clique da pronta busca a foto do bicho pelo ID. Corte `1655c3c1` sobre `9af8d785`. Render `dep-dckk2g0u01pc73fftt6g` Live **12:11 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.306**. Volta `9af8d785`. Ver CHECKPOINT.

**No ar (21/12d · v27.26.305):** trava de código repetido + clique das Prontas pelo ID. Corte `9af8d785` sobre `ee51b9fc`. Render `dep-dckjn8om7kps73au044g` Live **11:47 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.305**. Volta `ee51b9fc`. Ver CHECKPOINT.

**Loja dados (21/12d):** 6 barras órfãs saíram da linha sem cadastro; shampoo 950 virou barra extra do cadastro GM9503. Sem juntar os 15 GM. Sem zerar estoque. Ver CHECKPOINT.

**No ar (21/12c · v27.26.301):** dispenser — clique das Prontas reconstitui a arte gravada na loja. Corte `ee51b9fc` sobre `91c31e8d`. Render `dep-dckirj0n74is73a7k2h0` Live **10:47 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.301**. Volta `91c31e8d`. Ver CHECKPOINT.

**No ar (21/12b · v27.26.300):** dispenser — clique das artes prontas + botão Dispenser nas etiquetas. Corte `91c31e8d` sobre `ec2ad155`. Render `dep-dckien0m7kps73ars8d0` Live **10:20 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.300**. Volta `ec2ad155`. Ver CHECKPOINT.

**No ar (21/12 · v27.26.296):** fidelidade sem QR + borda e linha do dispenser. Corte `ec2ad155` sobre `4c7cd32d`. Render `dep-dckhq7ss728c73cv6v10` Live **09:36 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.296**. Volta `4c7cd32d`. Ver CHECKPOINT.

**No ar (20/12 · v27.26.282):** lista de clientes do PDV em lote. Corte `4c7cd32d` sobre `84577002`. Render Live **16:13 (São Paulo)**. Sem migrate. Volta `84577002`. Ver CHECKPOINT.

**Suspenso (20/12):** otimização do catálogo do PDV. Busca comum pode tirar o carimbo e baixar a lista inteira de novo. Trabalho da v27.26.290 fica guardado. Sem correção nova. Loja continua **v27.26.282**. Ver CHECKPOINT.

**Leitura (19/12):** não ler este arquivo inteiro. Só a linha de status mais recente, §0, §1, o módulo no §2 e as palavras-chave §3. Ver `modo-economico.mdc`.

**No ar (20/12 · v27.26.282):** lista de clientes do PDV em lote. Corte `4c7cd32d` sobre `84577002`. Sem migrate. Volta: `84577002`. Ver CHECKPOINT.

**Só no teste (19/12):** leitura econômica — roteiro e CHECKPOINT por trecho; no máximo 1 worker, perguntando antes. Sem migrate. Loja continua **v27.26.281**. Ver CHECKPOINT.

**No ar (19/12b · v27.26.281):** pacote foto — não some ao salvar · quadrado sem corte · PDV mostra foto · miniatura Cadastro · antigas inteiras na leitura. Corte `84577002` sobre `24b3d170`. Render `dep-dcjb860ae00c73a9rld0` Live **13:43 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.281**. Ctrl+F5. Ver CHECKPOINT.

**No ar (18/12c · v27.26.276):** Entrada NF foto overlay + Editar produto. Corte `24b3d170` sobre `c0554758`. Render `dep-dcipunvlk1mc73dmq3lg` Live **18:04 (São Paulo)**. Sem migrate. `/healthz` 200. PDV **v27.26.276**. Ctrl+F5. Ver CHECKPOINT.

**No ar (18/12b · v27.26.274):** foto na lista do cadastro + grade da nota + ESC no overlay. Corte `c0554758` sobre `0c3ad9a5`. Render `dep-dcipgf0n74is73dllbog` Live **17:32 (São Paulo)**. Sem migrate. `/healthz` 200. Ctrl+F5. Ver CHECKPOINT.

**No ar (18/12 · v27.26.244):** Lista Delivery + catálogo (frete/0165 · GPS · Zap comprovante Jacupiranga · operação/0164). Corte `0c3ad9a5` sobre `ec7e237f`. Render `dep-dcio6l8m7kps73899d3g` Live **16:03 (São Paulo)**. Migrate **0164+0165** OK. `/healthz` 200. Ctrl+F5. Ver CHECKPOINT.

**Loja dados (18/12 · NCM contab):** lote `ncm-contab-20261218-delta` — **23** NCM gravados, **13** já iguais, **416** fora, CSOSN 19×900→102. Sem push `producao`. Ver CHECKPOINT e Library `docs/ncm-loja-aplicado-20261218.md`.

**No ar (17/12b · v27.26.243):** colar foto + cofrinhos. Corte `ec7e237f` sobre `6504e6d1`. Render `dep-dci31mrl550s73eih600` Live **15:59 (São Paulo)**. 0170 OK no build. Smoke `/healthz` + PDV versão. Ctrl+F5. Sem overlay/Repasse neste envio.

**No ar (17/12 · v27.26.238):** só o ajuste de abertura e aviso do Repasse no PDV. Corte `6504e6d1` sobre `f5b65ceb`, sem migração nova; Render `dep-dci1qt8n74is73bi8ea0` Live, smoke público OK sem movimentação. Ver CHECKPOINT e `docs/PREP-REPASSE-PDV-1712.md`.

**Produção — Repasse (17/12):** corte isolado `f5b65ceb` enviado com autorização. HTML/CSS original preservado. Código novo servido no site e `/healthz` 200 confirmados. Conferência operacional dos caixas ainda não realizada; ver CHECKPOINT. Reversão `rollback/pre-repasse-original-1712`.

**Comportamento do agente:** `AGENTS.md` (preferências e regras; o nome não muda). **Este arquivo** só diz o que ler. **`banana.md`** é a memória da loja — não ler inteiro salvo a §5 daqui.

**Renan:** anexe `@banana-roteiro` (ou só descreva a tarefa — a rule Cursor já puxa este arquivo).

**No ar (17/12b):** colar foto + cofrinhos — CHECKLIST ÚNICO no `banana.md`.

**Só no teste (17/12 · Repasse):** Repasse com HTML/CSS original restaurado; transferência sem cofres nos dois sentidos, repetição segura, histórico preservado e abertura sem cálculo duplicado. Prova funcional local e overlay 190/190 OK. Corte antigo `9d3413f0` suspenso. Ver CHECKPOINT do `banana.md` para limites da prova e novo preparo.

**Novo corte preparado (17/12):** `deploy/prep-repasse-original-1712` @ `f5b65ceb`, base `f676789a`; dry-run e provas locais OK, HTML/CSS idênticos à loja. Migrate `0169`. Aguardar frase + senha e pausa; Chrome visual e concorrência Postgres ainda sem prova. Ver CHECKPOINT.

**Loja (16/12 · pacote NCM + holerite 13º):** NCM cadastro/duplicar + holerite **13º** (parcela/ano) · **v27.26.234** @ `f676789a` · Live **~17:11 BRT**, Render `dep-dchf0jjncjis739lmfgg` · `/healthz` 200 · volta: `git push origin cb96a2cd:producao` · `docs/ROLLBACK-CHECKLIST-1612-pacote-ncm-holerite.md`.

**Loja (16/12 · pacote unificado · base):** fotos lote + entrega #39 + **#44** via entregador + cupom **Dinheiro** auto · **v27.26.230** @ `cb96a2cd` · Live **~15:37 BRT**, Render `dep-dchdk23tqb8s73eaesqg` · **`NFC_E_AUTO_DINHEIRO=true`** (restart `dep-dche2i8473hc73d2108g` **Live ~16:08 BRT**) · `/healthz` 200 · rollback: `git push origin fc2fcea9:producao` · `docs/ROLLBACK-CHECKLIST-1612-pacote-unificado.md`.

**Loja (16/12 · base anterior):** **Busca rápida em Fotos em lote** · **v27.26.212** @ `fc2fcea9` · substituído pelo pacote .230 · Render `dep-dchap9942hec73ch35i0` desativado.

**Loja (16/12 · base anterior):** **LOTE FOTOS-AUTH2 + PDV-HIST + NFC-e vale** · **v27.26.208** @ `cc38a1c1` (árvore = prep `0c5b140c`) · base **`9cd033bf`** (v27.26.205). Volta do corte .212: `cc38a1c1`.

**Loja (16/12 · base):** **FOTOS-LOTE-GESTAO-AUTH** · **v27.26.205** @ `9cd033bf` · base **`2a5f3b65`**. Volta do lote 208: `9cd033bf`.

**Loja (16/12 · anterior):** **NFCE-REEMIT-DINHEIRO-CFOP386** · **v27.26.203** @ `2a5f3b65` · base **`5e125e74`**.

**Loja (16/12 · anterior):** **NFCE-CSOSN-900-EMIT** + **NFCE-REEMIT-UX** · **v27.26.202** @ `5e125e74` · base **`096c003e`**. Volta do corte CFOP386: `5e125e74`.

**Loja (16/12 · anterior):** hotfix **NFCE-CSOSN-SCHEMA225** · **v27.26.200** @ `096c003e`. Volta do corte 900: `096c003e`.

**Loja (15/12):** **PACOTE NFC + fotos Gestão** (base do hotfix) · **v27.26.196** @ `c61e4f3b`. Volta do hotfix NFC-e CSOSN: `c61e4f3b`. Pacote anterior: **v27.26.184** @ `6c9bc7c3`.

**Loja (15/12 · base anterior):** **LOTE NCM + FOTOS + PDV-INATIVO** · **v27.26.184** @ `6c9bc7c3` · Render `dep-dcgoa3flot8c73fern90`. Volta do lote NCM: `git push origin f81e0328:producao` · `docs/ROLLBACK-CHECKLIST-1512-ncm-fotos-pdv.md`.

**Fora do pacote (16/12):** RT-SN · Zap horário · resto do `teste`. Catálogo/frete/0164–0165 + Lista Delivery: corte **18/12** (passo 2).

**Fora deste pacote:** merge `teste` · catálogo/frete/Zap · FISCAL-PDF-CSOSN-MASSA · resto do checklist só-teste.

**Só no teste (16/12 · fora do pacote unificado):** catálogo/frete/0164–0165 · Zap · **FISCAL-PDF-CSOSN-MASSA** · **RH-HOLERITE-DECIMO** (13º imprimir) · autocomplete fotos v224+. **Loja Live:** pacote **v27.26.230** + flag dinheiro — CHECKPOINT 16/12.

**Só no teste (15/12):** **FISCAL-PDF-CSOSN-MASSA** — CSOSN/CFOP/origem em lote pelo PDF contador (`aplicar_fiscal_pdf_em_massa`), **depois** do import NCM. Sem migrate.

**Loja (09/12):** **PLANOGRAMA-EXPOSITOR + QR-ANIV-HTML** no ar · **v27.26.162** @ `27d31010`. Migrate **0163** no build. Render `dep-dccptn7lk1mc73ehca0g` **Live**. Volta: `git push origin 4c081ae5:producao`.

**Loja (07/12b):** **LINK-CURTO-CENTRO-VILA** (base) · **v27.26.159** @ `4c081ae5`. Sem migrate. Volta do corte 09/12: `4c081ae5`.

**Pronto p/ produção (09/12 → corte 18/12):** frete manual por bairro e botão **Pedidos online** no PDV. **Assumir** e **Retomar**. Migração **0165**. Handoff em `docs/ENTREGA-CURSOR-CATALOGO-PEDIDOS-ONLINE.md`.

**Pronto p/ produção (09/12 → corte 18/12):** indicador visual enquanto o catálogo busca a localização e confere o endereço. Sem migração.

**Pronto p/ produção (09/12 → corte 18/12):** botão de WhatsApp no comprovante e entrega só em Jacupiranga, com seleção de bairros e localidades do Agro Consulta. Sem migração adicional.

**Pronto p/ produção (09/12 → corte 18/12):** operação comercial do catálogo com reenvio seguro, validações, limites, cobertura e indicadores na Gestão. Migração **0164** cria três tabelas. Cobertura e condições de frete aguardam definição da loja. Ver `docs/CATALOGO-OPERACAO-COMERCIAL.md`.

**Só no teste (05/12b):** **RT-SN-CAD-FISCAL** — aba Fiscal do cadastro com Código IBS/CBS, classificação e atividade Simples (padrão comércio). Sem migrate. Ainda não na loja. **Próximo:** carga em massa / Excel.

**Só no teste (05/12):** **RT-SN-IBSCBS** — motor IBS/CBS do Simples no cupom e na nota (desligado por padrão). Schema PL_010h. Sem migrate. Ainda não na loja.

**Loja (04/12b):** **PLANOGRAMA-SAVE-CADASTRO** no ar · **v27.26.154** @ `888b5318`. Sem migrate. Volta: `git push origin fbbaa4ee:producao`.

**Loja (04/12):** **PLANOGRAMA-LEITURA** (base) · **v27.26.143** @ `fbbaa4ee`. Sem migrate. Volta do corte 04/12b: `fbbaa4ee`.

**Só no teste (03/12c):** **ZAP-HORARIO-LOJA** — horário, aviso de fora, ausência, texto do horário, confirmação, entrega, comprovante e lista de espera separados em Centro e Vila. O resto do Bot continua do número inteiro. Sem migrate. Ainda não na loja.

**Loja (03/12b):** **QR-MAPS-ROTA** no ar · **v27.26.142** @ `6c447d71`. Sem migrate. Render `dep-dc8rqce8bjmc73cecuog` **Live**. **Como chegar** = rota GPS → **Gm Agro Mais**. Volta: `git push origin 64535d10:producao`.

**Loja (03/12):** **QR-PUBLICO-BANNER** (base) · **v27.26.139** @ `64535d10`. Migrate **0162**. Volta do corte 03/12b: `64535d10`.

**Loja (02/12d):** lote **SEFAZ + RH + Delivery/NF-EAN** (base) · **v27.26.134** @ `6fc403f5`. Migrate **0161**. Volta do corte 03/12: `6fc403f5`. Também no teste (só doc): **AGENTS-AT-CLOUD** · **v27.26.129**.

**Loja (01/12e):** **DELIVERY-EMB-PESO** (base) · **v27.26.127** @ `e7aa4e5e`. Sem migrate. Volta do corte 02/12d: `e7aa4e5e`.

**Loja (01/12d):** **LOTE Pedido UX + Delivery busca** (base) · **v27.26.126** @ `c5939617`. Sem migrate. Volta do pacote 01/12e: `c5939617`.

**Loja (01/12):** **SISTAPP-PEDIDO-MANUAL** (base do lote) · **v27.26.120** @ `7f24d5b3`. Sem migrate. Volta do lote: `7f24d5b3`.

**Loja (30/11c):** catálogo **HOME-ORDEM + AUDITORIA + FOTO-A11Y** · **v27.26.119** @ `4fc4e8c6` (base do corte 01/12). Migrate **0160** no build. Volta: `git push origin 00d27d31:producao`.

**Loja (30/11b):** **CATALOGO-VITRINE** no ar · **v27.26.116** @ `00d27d31`. Sem migrate. Vitrine do celular: esgotado, lista 24, tamanhos no card. Volta: `git push origin 8ec8f28f:producao`.

**Loja (30/11):** **SISTAPP-HUB-CATALOGO** no ar · **v27.26.108** @ `8ec8f28f`. Sem migrate. Catálogo na 3ª do SistApp; Tarefas por último. Volta: `git push origin 139d74b9:producao`.

**Loja (26/11b):** **VENDAS-GAVETA-HORA** no ar · **v27.26.107** @ `139d74b9`. Sem migrate. Gaveta mostra a diferença e a hora da leitura. Volta: `git push origin c3526a16:producao`.

**Loja (26/11):** **PDV-ETQ-NOME** no ar · **v27.26.105** @ `c3526a16`. Sem migrate. Aviso mostra o nome e produto novo não entra. Volta: `git push origin 21fd9bb3:producao`.

**Loja (25/11d):** **BUSCA-CADASTRO** no ar · **v27.26.102** @ `21fd9bb3`. Sem migrate. Gestão busca código com 4 dígitos ou mais. Volta: `git push origin fe7ff673:producao`.

**Loja (25/11c):** **BUSCA-COD-FORN** no ar · **v27.26.100** @ `fe7ff673`. Sem migrate. PDV e entrada de nota ok. A tela de gestão ainda esperava 8 dígitos. Volta: `git push origin 3143bbb8:producao`.

**Loja (25/11b):** **PLANILHA-IGUAL** enviada · **v27.26.99** @ `3143bbb8`. Sem migrate. Até o build, no ar segue o que já estava. Volta: `git push origin d6b22afb:producao`.

**Loja (25/11):** **PDV-ETQ-CENTRO** + **CAD-COD-FORN-MANUAL** enviados · **v27.26.98** @ `d6b22afb`. Sem migrate. Até o build, no ar segue **v27.26.95** @ `5a6d514f`. Volta: `git push origin 5a6d514f:producao`.

**Loja (24/11):** **NF-PRECO-PACOTE** + **PDV-ETQ-PEDIDO** enviados · **v27.26.95** @ `5a6d514f`. Sem migrate. Até o build, no ar segue **v27.26.86** @ `a7fa0150`. Volta: `git push origin a7fa0150:producao`.

**Loja (23/11):** os três enviados · **v27.26.86** @ `a7fa0150`. Troca de preço, aba 10 e barras do cartão. Tabela nova no build. Até o build, no ar segue **v27.26.85** @ `b45d9cbc`. Volta: `git push origin b45d9cbc:producao`.

**Loja (21/11b):** **CARTAO-FOLHA-BRANCO** enviada · **v27.26.85** @ `b45d9cbc`. Barras no retângulo branco e QR no quadrado branco. Sem migrate. Não mexe em PDV, caixa nem venda. Até o build, no ar segue **v27.26.84** @ `7431376a`. Volta: `git push origin 7431376a:producao`.

**Loja (21/11):** **CARTAO-FOLHA** enviada · **v27.26.84** @ `7431376a`. Barras mais grossas e QR maior na folha nova. Sem migrate. Não mexe em PDV, caixa nem venda. O cartão já impresso não muda. Até o build, no ar segue **v27.26.83** @ `59ce4326`. Volta: `git push origin 59ce4326:producao`.

**Loja (19/11d):** **CARTAO-PORTAL** enviada · **v27.26.83** @ `59ce4326`. Página do celular: Minhas compras e Meu aniversário. Migrate **0157** no build. Não mexe em PDV, caixa nem venda. Até o build, no ar segue **v27.26.82** @ `fb15ae8a`. Volta: `git push origin fb15ae8a:producao`.

**Loja (19/11c):** **PDV-PEDIR-LOJA-PAUSA** enviada · **v27.26.82** @ `fb15ae8a`. Botão Pedir loja cinza, aviso no clique, sem apito. Sem migrate. Até o build, no ar segue **v27.26.81** @ `59f184fa`. Volta: `git push origin 59f184fa:producao`.

**Loja (19/11b):** **VENDAS-MOBILE-VISUAL-2** enviada · **v27.26.81** @ `59f184fa`. Só o desenho do card escuro, o R$ da previsão e o espaço. Sem migrate. Até o build, no ar segue **v27.26.80** @ `76ac13ac`. Volta: `git push origin 76ac13ac:producao`.

**Loja (19/11):** **VENDAS-MOBILE-VISUAL** enviada · **v27.26.80** @ `76ac13ac`. Só o desenho do painel de Vendas e os seis meses fechados. Sem migrate. Até o build, no ar segue **v27.26.79** @ `ef23e2e7`. Volta: `git push origin ef23e2e7:producao`.

**Loja (18/11d):** **CARTAO-QR-TELA** enviada · **v27.26.79** @ `ef23e2e7`. Só a aparência da página do celular. O QR impresso não muda. Sem migrate. Até o build, no ar segue **v27.26.78** @ `bd27b758`. Volta: `git push origin bd27b758:producao`.

**Loja (18/11c):** **CARTAO-QR** enviada · **v27.26.78** @ `bd27b758`. Só a página do QR. O QR impresso não muda. Sem migrate. Até o build, no ar segue **v27.26.77** @ `2b90880a`. Volta: `git push origin 2b90880a:producao`.

**Loja (18/11):** corte **v27.26.77** enviado @ `2b90880a`. Cadastro pela nota, cartão (tabela **0156** no build), imposto no boleto e o texto das regras. Até o build, no ar segue **v27.26.76** @ `f58903ed`. Volta: `git push origin f58903ed:producao`.

**Loja (15/11c):** **PDV-ZAP-AVISO** enviada · **v27.26.74** @ `b102a9ca`. Janela verde quando o orçamento vai no Zap. Sem migrate. Até o build, no ar segue **v27.26.73** @ `b25069cf`. Volta: `git push origin b25069cfbd01f37fe580d0e48e070f9dde057718:producao`.

**Loja (15/11b):** **PDV-ZAP-TOKEN** enviada · **v27.26.73** @ `b25069cf`. A chave do botão **Loja** é a mesma do SistApp. Sem migrate. Até o build, no ar segue **v27.26.72** @ `fcad7061`. Volta: `git push origin fcad7061de0c3594df1b8b66a8453da68e6fb0f4:producao`.

**Loja (15/11):** **PDV-ZAP-ORCAMENTO** enviada · **v27.26.72** @ `fcad7061`. Botão **Loja** encaminha o orçamento para o Zap. Sem migrate. Volta: `git push origin fba12fa1a3ea1e2829fe951bb0c793885d8c2d63:producao`.

**Loja (16/11b):** **GM-VENDAS-BAND** enviada · **v27.26.76** @ `f58903ed`. Só a API de leitura. Sem migrate. Até o build, no ar segue **v27.26.75** @ `a094cbcf`. Volta: `git push origin a094cbcf:producao`.

**Loja (16/11):** **CÂMERA + PULSO** enviada · **v27.26.75** @ `a094cbcf`. Câmera abre na hora. Pulso no painel de Vendas. Cartão ficou de fora. Sem migrate. Até o build, no ar segue **v27.26.74** @ `b102a9ca`. Volta: `git push origin b102a9cae0c05b2d8f0e441aff9fefa0b15eeb80:producao`.

**Loja (13/11h):** **ENTREGA-HORA-LOJA** + **SISTAPP-CAMERA-LOCAL** enviadas · **v27.26.66** @ `edb926e2`. Sem migrate. Até o build, no ar segue **v27.26.65** @ `3b9fc063`. Volta: `git push origin 3b9fc063612d72754a0ac3a657b68a78fdb56bba:producao`.

**Loja (13/11f):** **ZAP-UA** enviada · **v27.26.64** @ `b4e09b5f`. O Zap recusava a loja porque a chamada ia como robô. Sem migrate. Até o build, no ar segue **v27.26.63** @ `af47c597`. Volta: `git push origin af47c5970da0d0f746b7d6e845404f77d03009ab:producao`.

**Loja (13/11e):** **ZAP-SISTAPP-HOST** enviada · **v27.26.63** @ `af47c597`. A loja chama `zap.zapsistvale.online`. Sem migrate. Até o build, no ar segue **v27.26.62** @ `eb34cf2a`. Volta: `git push origin eb34cf2aeef01b228483a1e97b5e455eaeed656d:producao`. O Zap do PC 2 ainda precisa sair do `.58` (portinha `480715c5`).

**Loja (13/11):** **CAMERA-TRAS-FIXA** + **WA-PIN-PC** enviadas · **v27.26.59** @ `418fb789`. Sem migrate. Até o build, no ar segue **v27.26.58** @ `ee330433`. Volta: `git push origin ee3304332d77f0d91f6565bb84cfcfd1e81263b0:producao`.

**Loja (11/11c):** **SISTAPP-TROCA-CAMERA** enviada · **v27.26.57** @ `007e9bfc`. Sem migrate. Até o build, no ar segue **v27.26.56** @ `c8256c26`. Volta: `git push origin c8256c2664d86d5d9c79cc974d5bc10b104666d7:producao`.

**Loja (11/11d):** **SISTAPP-CAMERA-TRASEIRA** enviada · **v27.26.58** @ `ee330433`. Sem migrate. Até o build, no ar segue **v27.26.57** @ `007e9bfc`. Volta: `git push origin 007e9bfc4b0ade40a68bc2a5ddcdbdbc343a2858:producao`.

**Checklist único (11/11e):** **SISTAPP-CAMERA-TRAS-FIXA** — enviado no corte **13/11** · **v27.26.59** @ `418fb789`.

**Loja (03/11 · PR 479):** **WA-ORIGIN-PC** — ✅ **Live v27.26.49** @ `2d002112`. Migrate **0154** OK. `/healthz` = ok. Volta: `rollback/pre-v272649-0311-wa-origin-pc` (`39b447ad`). Revert: `git push origin rollback/pre-v272649-0311-wa-origin-pc:producao`.

**Loja (11/11b):** **v27.26.56** enviada @ `c8256c26`. Só destravar a Entrada de NF. Sem migrate. Até o build, no ar segue a tela travada da v27.26.55. Volta: `rollback/pre-v272656-1111b-entrada-nf-js`. Revert: `git push origin rollback/pre-v272656-1111b-entrada-nf-js:producao`.

**Loja (11/11):** **v27.26.55** enviada @ `2a49ba66`. Entra: unificar fornecedor na nota, Point já pago grava a venda + log do PDV, PIN da saída grava quem digitou. Migrate **0155** no build. Até o build terminar, no ar segue **v27.26.53** @ `af7af8cc`. Volta: `rollback/pre-v272655-1111-loja-3`. Revert: `git push origin rollback/pre-v272655-1111-loja-3:producao`.

**Loja (04/11d):** **RH-FAIXA-SALARIAL** — enviado `af7af8cc` (**v27.26.53**). Migrate **NÃO**. Até o build terminar, no ar segue **v27.26.52** @ `43ee490c`. Volta: `rollback/pre-v272653-0411d-rh-faixa`. Revert: `git push origin rollback/pre-v272653-0411d-rh-faixa:producao`.

**Loja (04/11c):** **RH-DECIMO-SUGESTAO** — enviado `43ee490c` (**v27.26.52**). Migrate **rh.0009** no build. Até o build terminar, no ar segue **v27.26.51** @ `fda8cef1`. Volta: `rollback/pre-v272652-0411c-rh-decimo-sugestao`. Revert: `git push origin rollback/pre-v272652-0411c-rh-decimo-sugestao:producao`.

**Loja (04/11b):** **RH-DECIMO-TERCEIRO** — enviado `fda8cef1` (**v27.26.51**). Migrate **rh.0008** no build. Até o build terminar, no ar segue **v27.26.50** @ `74277aa0`. Volta: `rollback/pre-v272651-0411-rh-decimo`. Revert: `git push origin rollback/pre-v272651-0411-rh-decimo:producao`.

**Loja (04/11):** **PDV-ENTREGA-CAIXA-FECHADO** — enviado `74277aa0` (**v27.26.50**). Migrate **NÃO**. Até o build terminar, no ar segue **v27.26.49** @ `2d002112`. Volta: `rollback/pre-v272650-0411-entrega-caixa-fechado`. Revert: `git push origin rollback/pre-v272650-0411-entrega-caixa-fechado:producao`.

**Loja (03/11c):** **RH-HOLERITE-VISUAL** enviado · **v27.26.48** @ `39b447ad`. Migrate **NÃO**. Volta: `rollback/pre-v272648-0311c-rh-holerite-visual` (`7c9e5326`). Revert: `git push origin rollback/pre-v272648-0311c-rh-holerite-visual:producao`.

**Loja (03/11b):** **RH-FOLHA-IMPRESSAO-EXCEL** enviado · **v27.26.47** @ `7c9e5326`. Migrate **NÃO**. Volta: `rollback/pre-v272647-0311b-rh-folha-impressao` (`23bacb6d`). Revert: `git push origin rollback/pre-v272647-0311b-rh-folha-impressao:producao`.

**Loja (03/11):** **RH-FOLHA-LINHAS** enviado · **v27.26.46** @ `23bacb6d`. Volta: `rollback/pre-v272646-0311-rh-folha-linhas` (`1ef48ced`).

---

---

## 0. Regras duras (ler sempre) · atualizado 30/07/2026

### 0.1 Dados no Postgres (multi-PC)

- Loja = **vários PCs** (duas lojas). Nada operacional pode viver **só** num PC, no browser (`localStorage`) ou só no Mongo.
- **Postgres = fonte da verdade** (vínculo NF, rascunho, preço/overlay, estoque Agro, **presets de etiquetas**, filtros Folha saldo, financeiro quando já migrado). PC local = prova rápida; Mongo = espelho legado — **não** é seguro para vínculo NF.
- Assistente: gravar no **PG**, commit das correções importantes; **nunca** deixar vínculo / nota / preço / estoque / financeiro / **preset / filtro salvo da loja** só no PC, localStorage ou Mongo.
- Exemplos: `EntradaNfeVinculoAgro` · `EtiquetaPresetAgro` · `ComprasFolhaSaldoFiltroPreset`.
- **Erro já cometido:** presets de etiquetas em `localStorage` → sumiam nos outros PCs. **Corrigido** → Postgres (`ETQ-PRESET-PG`).

### 0.2 Git — push `teste` ao fechar entrega · produção só com senha (30/07/2026)

| Ação | Regra |
| ---- | ----- |
| **Fechar entrega** (fix/feature/pacote) | `commit` em `teste` + **`git push origin teste`** — **sempre**, **sem** pedir autorização |
| **Meio de tarefa / WIP quebrado** | **Não** push obrigatório (evita lixo no remoto) |
| **Validar** | PC local (`docs/TESTE-LOCAL.md`) — Render free **não** é gate |
| **Loja / `producao`** | **Só** frase explícita + senha `99738595` na **mesma** mensagem |
| **2 repositórios Git?** | **Não** — `teste` (backup+rascunho) e `producao` (loja) bastam; histórico reverte bug |

**Por quê:** se o PC estragar, o código já está no GitHub. Bug no `teste` **não** quebra a loja.

### 0.3 Branch — Cloud fica em `teste` · proibido `cursor/…` (11/11/2026, Renan)

Renan trabalha **só pelo Cloud**. O menu **teste** do chat novo é o branch de trabalho, não um ponto de partida para outro.

| Ação | Regra |
| ---- | ----- |
| **Branch do chat** | Ficar em **`teste`**. Commit e push **direto** em `origin/teste`. |
| **Proibido** | Criar, fazer checkout ou deixar no remoto branch `cursor/…`, `deploy/…`, `rollback/…` ou `producao-backup-…`. |
| **Se o chat já abriu num `cursor/…`** | Trazer os commits para `teste`, push em `teste`, e **apagar** o `cursor/…` no GitHub antes de encerrar. |
| **Remoto** | Só **`teste`**, **`producao`** e **`whatsapp`**. |
| **`whatsapp`** | Outro projeto. Só mexer nele se a tarefa for WhatsApp. Não criar branch em cima. |
| **`producao`** | Continua só com frase + senha na mesma mensagem. |

O menu **Cloud** do chat escolhe a máquina, **não** o branch. Não existe interruptor na tela para “ficar no branch”. Esta regra substitui esse interruptor.

Detalhe no topo do `banana.md` (bloco **Teste / backup GitHub**).

### 0.4 Checklist → preparação → loja (30/11/2026, Renan; reforço 30/11e)

Três passos distintos. **Preparar ≠ loja.** Checklist no passo 1 é **automático** (Renan **não** pede «manda pro checklist»).

| Passo | Momento | O que fazer |
| ----- | ------- | ----------- |
| **1** | **Entrega fechada** (commit + push `teste`) | Assistente registra **sozinho** no CHECKPOINT / checklist do `banana.md` como **🟡 só no teste**; atualiza a tabela «Só no teste agora» e o topo deste roteiro. **Não** marcar «pronto para produção» sozinho. Dizer em português o que ficou só no teste. |
| **2** | **Renan pede preparar / juntar / deixar pronto** | Pegar o que está **só no teste** no lote/assunto; armar corte (patch + script); provas do path; **mudar status para pronto para produção**. Ainda **não** push `producao`. |
| **3** | **Frase + senha** (mesma mensagem) | Só então `--exec` / push loja. Depois: status **no ar** / Live e limpar «aguarda senha». |

**Fala do Renan (só passos 2 e 3):** linguagem de loja. Ex.: *«pega tudo do checklist e prepara»*, *«deixa pronto pra produção»*, *«ordem da tela do catálogo»*. Não exigir código interno (`HOME-ORDEM` etc.). Apelido técnico fica só no banana para o assistente.

**Não confundir:** «prepara o corte» = passo 2 (ainda não sobe). Loja = passo 3 (frase + senha).

**Não entra no checklist:** pergunta, explicação, ideia solta, WIP quebrado.

Também em `AGENTS.md` (seção Checklist → loja) e no topo do `banana.md`.

---

## 1. Todo chat — ordem fixa

```
1. Ler ESTE arquivo por trecho (19/12/2026): linha de status mais recente, §0, §1, linha do módulo no §2 e palavras-chave §3. Não ler o diário antigo do topo nem este arquivo inteiro, salvo se a tarefa pedir.
2. Ler banana.md linhas 1–41 (regras duras: produção, teste, registro)
3. Ler banana.md §0 TL;DR (seção «## 0.»)
4. CHECKPOINT: grep no banana.md pela palavra-chave do módulo (tabela §3)
   → ler só os blocos ### que baterem + a linha de versão (teste/loja)
   → proibido abrir o CHECKPOINT inteiro
5. Seguir fluxograma §2 conforme a tarefa
6. Se §2 não cobrir → escada §4
```

**Não** ler o banana inteiro salvo §5.

---

## 2. Fluxograma por tarefa

Escolha o ramo que mais se aproxima. Leia **na ordem**; pare quando tiver contexto suficiente.

### 2.1 Qual módulo / tela?

| Se a tarefa é sobre… | Ler em `banana.md` | Extra |
| -------------------- | ------------------ | ----- |
| **PDV** — `/consulta/`, `/pdv/checkout/`, carrinho, F8, promo, overlay topbar | `### 4.2` | CHECKPOINT: `PDV`, `F8`, `wizard`, `overlay` |
| **Cadastro ERP** — `/produtos/cadastro-erp/`, planilha Excel | `### 4.6` (cadastro) | CHECKPOINT: `cadastro`, `ERP`, `planilha`, `busca cadastro` · Excel ↓ fornecedores: **§9** |
| **Gestão de Produtos** — `/produtos/cadastro-erp/`. A URL antiga `/produtos/gestao/` redireciona | `### 4.6` (cadastro) | CHECKPOINT: `gestão`, `cadastro`, `gestao` |
| **NFC-e / cupom fiscal** | `### 4.3` | `docs/NFCE-PRODUCAO.md` se produção SEFAZ |
| **Vendas / devolução** | `### 4.3` (devolução) + `### 4.4` | CHECKPOINT: `devolução`, `FL-017` |
| **Clientes / fiado** | `### 4.5` + trecho fiado em `### 4.2` se PDV | CHECKPOINT: `fiado`, `cliente`, `F8` |
| **Entrada NF** | `### 4.7` | CHECKPOINT: `entrada`, `NF` |
| **NF-e saída 55 (DANFE A4)** | CHECKPOINT: `NFE-SAIDA`, `nfe/saida` | `docs/PLANO_TELA_EMISSAO_NFE_55.md` · **§88** |
| **Estoque / ajuste / sync** | `### 4.8` | `docs/ESTOQUE_AGRO_FONTE_DA_VERDADE.md` |
| **Compras** | `### 4.9` | CHECKPOINT: `compras` |
| **Lançamentos / CP / CR / DRE** | `### 4.10` | Se corte Mongo/PG: `### WIP` lançamentos (~L771–1020) · CHECKPOINT: `Lançamentos`, `CP`, `Postgres` |
| **Caixa** — abrir, fechar, sangria, gaveta | `### 4.11` | CHECKPOINT: `caixa`, `Caixa` |
| **RH** — folha, vale, ficha | `### 4.12` | CHECKPOINT: `RH`, `folha` · ajuda na tela: `rh/templates/rh/includes/rh_help_agents.html` |
| **Home / BI** — `/`, gráficos | `### 4.1` | CHECKPOINT: `BI`, `dashboard`, `gastos` |
| **Relatórios** — Central `/relatorios/`, filtros cat/sub 1–4, ABC, ranking | `### 4.1` (bullet Central) + CHECKPOINT `relatórios` | Filtros: período · **categoria** · **sub 1/2/3/4** (combinar) · agrupar · **500 cat/sub → ✅ Live v18.26.1** (Renan OK 28/08) |
| **Entregas** — `/entregas/`, rota terça, painel | CHECKPOINT: `entrega`, `entregas`, `FL-006`, `FL-031` | Fluxo loja: PDV → retorno entregador → baixa PDV |
| **WhatsApp lojas** — `/atendimento-whatsapp/`, QR, filas Centro/Vila | `### 4.16` | CHECKPOINT: `WhatsApp`, `WA-ATEND-QR` |
| **Tarefas / pendências** — hub `/vendas/lojas/` → Tarefas | CHECKPOINT: `Tarefas`, `pendências`, `Vendas lojas` | PIN + timeline em `tarefas/` |
| **Fotos produto** — hub `/vendas/lojas/` → Fotos | CHECKPOINT: `Fotos`, `FOTOS-PRODUTO` | Busca+bip+até 4 fotos · `views_fotos_produto` |

### 2.2 Tipo de mudança (somar ao ramo acima)

| Se for… | Ler também |
| ------- | ---------- |
| **Layout / visual / fonte / botão** | `### 4.14` · `AGENTS.md` (preferências de tela) |
| **Só backend / API / bug dados** | § do módulo (§2.1) — **não** precisa §4.14 |
| **Deploy teste** (prova) | Topo L27–35 · CHECKPOINT «Prova = local» — Renan valida **no PC**; **não** Render staging free |
| **Deploy produção / cherry loja** | Topo L22–31 · `## 3` até `### 3.2` · CHECKPOINT deploy loja · **parar e confirmar** com Renan |
| **Desvinculação Mongo / corte ERP** | `### 4.15` + `### Checklist — corte total` · escada §5 (ler muito) |
| **Variável `.env`** | `## 5` |
| **Dúvida «como usar o Cursor»** | `## 6` |

### 2.3 Árvore rápida (texto)

```
Tarefa
 ├─ Deploy produção? → topo L22-31 + §3.2 + CHECKPOINT deploy → §5 se conflito
 ├─ Módulo conhecido? → tabela §2.1 → (+ §2.2 se visual/deploy)
 ├─ Só pergunta / explicar? → §0 + CHECKPOINT grep → fim
 └─ Não sei o módulo → §4 inteiro (### 4.1–4.14) + CHECKPOINT → ainda falta? → §5
```

---

## 3. Palavras-chave CHECKPOINT (grep)

Usar **Grep** em `banana.md`, seção `## CHECKPOINT`, com 1–3 termos:

`PDV` · `cadastro` · `gestão` · `gestao` · `caixa` · `fiado` · `F8` · `RH` · `folha` · `Lançamentos` · `CP` · `NF` · `entrada` · `compras` · `estoque` · `relatórios` · `relatorio` · `deploy` · `loja` · `teste` · `v6` · `Mongo` · `overlay` · `Chrome` · `WhatsApp` · `WA-ATEND` · `Tarefas` · `pendências` · `Vendas lojas` · `Fotos` · `FOTOS-PRODUTO`

Ler no máximo **5** subseções `###` que baterem + a linha **Versão app**.

---

## 4. Escada se faltou contexto

| Degrau | Quando | Ler |
| ------ | ------ | --- |
| **A** | Roteiro + §2 não bastou | `## 4` completo (mapa módulos, ~L390–611) |
| **B** | WIP financeiro / desvinculação ativa | Blocos `### WIP` / `### PRÓXIMO` entre L771–1030 |
| **C** | Histórico de incidente citado pelo Renan | Grep CHECKPOINT pelo número da versão ou FL-xxx |
| **D** | Ainda ambíguo | `banana.md` **inteiro** (§5) |

---

## 5. Quando ler `banana.md` INTEIRO

- Renan pediu *«lê o banana inteiro»* ou *«contexto completo»*
- Deploy **produção** com cherry-pick de vários pacotes
- Desvinculação Mongo / migração Postgres em andamento
- Retomar trabalho após **semanas** ou chat muito resumido pelo Cursor
- Degrau **D** da escada §4

---

## 6. Manutenção (assistente)

| Evento | Atualizar |
| ------ | --------- |
| Novo módulo grande no §4 | Linha na tabela §2.1 |
| Nova palavra CHECKPOINT recorrente | §3 |
| Mudança na regra de leitura | Este arquivo + `.cursor/rules/agro-consulta.mdc` §0 |
| WIP / deploy / decisão | `banana.md` CHECKPOINT (como hoje) |
| **Deploy loja concluído** | No `banana.md`: registrar Live **e limpar** badges «pronto para envio / aguarda senha» do que **já subiu** (vira ✅ enviado). Renan 23/07: *limpar sempre o que já foi enviado*. |

*Não* duplicar WIP aqui — só o **mapa de leitura**.

---

## 7. Checklist único — path CAIXA-DEVOL-DINHEIRO-MP (loja v17.84)

Verificação **23/08/2026**. Um só checklist. Tudo cruzado com código + **118** provas do path + 41 Fechar-loja + 68 repasse.

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CAIXA-DEVOL-DINHEIRO-MP** | ✅ **enviado / Live v17.84** | **NÃO** |
| 2 | **PDV-BALANCA-UI-CAIXA** | ✅ Live v17.83 (permanece) | **NÃO** |
| 3 | **PDV-BALANCA-KG-VIVO** | ✅ Live v17.82 (permanece) | **NÃO** |
| 4 | **NFCE-DEST-CNPJ** | ✅ Live v17.81 (permanece) | **SIM** (`0099`) |

- [x] Venda devolvida do turno **continua** no esperado da maquininha
- [x] Caso loja: débito MP 49 + 5,90 → esperado MP **54,90** · gaveta **abre − 49**
- [x] Pix MP e crédito MP + devolução em dinheiro: pinpad fica; gaveta cai
- [x] Cielo não vaza para o Point
- [x] FL-017 dinheiro+dinheiro: esperado = abertura
- [x] Aviso amarelo só cartão/Pix → dinheiro (não no FL-017)
- [x] Parcial / outro turno / sangria cobertos
- [x] Auto (MP / fiado / vale / cashback) = esperado · sem rascunho · `readonly`
- [x] API `escopo=loja` não mistura Centro × Vila
- [x] Relatório de caixa não duplica movimento de devolução
- [x] Sem migrate

**Status: enviado / Live v17.84.** Rollback: tag `rollback/pre-caixa-devol-dinheiro-mp-v17.83` @ `8bb72875` · `docs/ROLLBACK-CAIXA-DEVOL-DINHEIRO-MP.md`. Prova: `scripts/verify_caixa_devolucao_dinheiro_mp_path.py` (118/118).

---

## 8. Checklist — path PDV-PRECO-MANUAL-FORMA (loja v18.50)

Preço digitado no carrinho **não** volta ao lista ao escolher forma.

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-PRECO-MANUAL-FORMA** | ✅ **Live v18.50** | **NÃO** |

**Prova (histórico):** `scripts/verify_pdv_preco_manual_forma.py`. Lote atual pendente: **§10**.

---

## 9. Checklist — path CAD-XLSX-ULT-FORN (loja v18.02 · conferido 28/08/2026)

Excel ↓ do cadastro: colunas opcionais **Últ. / 2º / 3º fornecedor** (Entrada NF Agro). Cruzado com tip `origin/producao` @ **v18.27+**.

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CAD-XLSX-ULT-FORN** | ✅ **Live v18.02+** · Renan OK **28/08** | **NÃO** |

- [x] Cherry só deste pacote (24/08) — commits `8502f2c` · `5af9b6c` · `5e7c284` ainda ancestrais do tip
- [x] `FORNECEDOR_EXPORT_KEYS` / `enriquecer_rows_ultimos_fornecedores` no tip
- [x] `ultimos_fornecedores_por_produto_ids` (lote, não N+1)
- [x] Checkboxes JS `fornecedor_compra_1..3` no Excel ↓
- [x] Excel ↑ ignora essas colunas
- [x] Sem migrate
- [x] Rollback: tag `rollback/pre-cad-xlsx-ult-forn-v17.84` @ `da7c1cb` · branch backup · `docs/ROLLBACK-CAD-XLSX-ULT-FORN.md`

**Status: fechado / Live.** Renan 28/08: *«já foi resolvido»* — sem ação nova. Detalhe CHECKPOINT em `banana.md`.

---

## 10. Checklist único — lote 28/08b (loja **v18.64**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CP-NE-BUSCA-EMPRESA** | ✅ **Live v18.64** | **NÃO** |
| 2 | **REPASSE-COFRINHO-ACUM** | ✅ **Live v18.64** | **SIM** (`0102` no-op) |
| 3 | **PDV-MODO-POR-FORMA** | ✅ **Live v18.64** | **NÃO** |
| 4 | **REPASSE-PDV-OVERLAY-LIMPO** | ✅ **Live v18.64** | **NÃO** |

**Status: enviado / Live v18.64.** `producao` @ `5e6e44a`. Rollback: tag `rollback/pre-lote-checklist-2808b-v18.50` @ `4836ec1` · `docs/ROLLBACK-LOTE-CHECKLIST-2808b.md`.

---

## 11. Checklist único — lote 28/08c (loja **v18.72**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **NS-ESCOLHA-EMP** | ✅ **Live v18.72** | **NÃO** |
| 2 | **REPASSE-PDV-OVERLAY-POPUP** | ✅ **Live v18.72** | **NÃO** |
| 3 | **CP-EMP-PG-FALLBACK** | ✅ **Live v18.72** | **NÃO** |

**Status: enviado / Live v18.72.** `producao` @ `ae126d9`.  
**Rollback:** tag `rollback/pre-lote-checklist-2808c-v18.64` @ `5e6e44a` · branch `producao-backup-pre-v1872-lote-checklist-20260828` · `docs/ROLLBACK-LOTE-CHECKLIST-2808c.md` · **só** frase+senha.  
**Smoke:** healthz ok · home **18.72** · PDV/consulta **200**.

---

## 12. Checklist único — lote 29/08b (loja **v19.01**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REPASSE-HERO-LOTE** | ✅ **Live v19.01** | **NÃO** |
| 2 | **TABELA-PRECO-FORMA** | ✅ **Live v19.01** | **SIM** (`produtos.0104`) |
| 3 | **PDV-PEDIR-CUPOM-QTD** | ✅ **Live v19.01** | **SIM** (`estoque.0020`) |

**Status: enviado / Live v19.01.** `producao` @ `7c69fbc`.  
**Rollback:** tag `rollback/pre-lote-checklist-2908b-v18.83` @ `d836982` · branch `producao-backup-pre-v1901-lote-checklist-20260829` · `docs/ROLLBACK-LOTE-CHECKLIST-2908b.md` · **só** frase+senha.  
**Smoke:** healthz ok · home/consulta/PDV **200** · badge **v19.01** · Ctrl+F5 · tabelas % **inativas**.

---

## 13. Checklist único — lote 29/08g (loja **v19.60**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1–7 | **REPASSE-*** (formula·campos·totais·contraste·3OK·ghost·aviso) | ✅ **Live v19.60** | **NÃO** |
| 8 | **PIN-OPERADOR-QUEM** | ✅ **Live v19.60** | **NÃO** |
| 9 | **NFCE-DESC-ITENS** | ✅ **Live v19.60** | **NÃO** |
| 10 | **PDV-CUPOM-DINHEIRO** | ✅ **Live v19.60** | **NÃO** |
| 11 | **CAD-EXCLUIR-MSG-STAFF** | ✅ **Live v19.60** | **NÃO** |
| 12 | **CAD-VAL-ESPELHO** | ✅ **Live v19.60** | **NÃO** |
| 13 | **PDV-PEDIR-ESCRITO-UX** | ✅ **Live v19.60** | **NÃO** |
| 14 | **NF-ESTOQUE-BLOQUEIO-FALSO** | ✅ **Live v19.60** | **NÃO** |
| 15 | **PDV-CHAT-LOJA** | ✅ **Live v19.60** | **SIM** (`produtos.0105`) |

**Status: enviado / Live v19.60.** `producao` @ `460e1c7`.  
**Rollback:** tag `rollback/pre-lote-checklist-2908g-v19.02` @ `6b1eeed` · branch `producao-backup-pre-v1960-lote-checklist-20260829` · `docs/ROLLBACK-LOTE-CHECKLIST-2908g.md` · **só** frase+senha.  
**Smoke:** healthz ok · home/consulta/PDV **200** · badge **v19.60** · Ctrl+F5. **Pendente SOLO:** `BI-META-C-VILA-RAMP`.

---

## 14. Checklist único — lote 30/08 (`deploy/prep-checklist-3008` · alvo loja **v19.83**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-TRANSF-FORCADA** | ✅ **Live v19.83** · prova **88/88** | **NÃO** |
| 2 | **PDV-ENTER-SEM-IMP** | ✅ **Live v19.83** · prova **41/41** | **NÃO** |
| 3 | **CAIXA-DEVOL-MP-MESMA** | ✅ **Live v19.83** · prova **171/171** | **NÃO** |
| 4 | **NFCE-REEMIT-TIMEOUT** | ✅ **Live v19.83** · prova **38/38** | **NÃO** |

**Status: enviado / Live v19.83.** `producao` @ `09d5968`.  
**Rollback:** tag `rollback/pre-lote-checklist-3008-v19.63` @ `71eea32` · branch `producao-backup-pre-v1983-lote-checklist-20260830` · `docs/ROLLBACK-LOTE-CHECKLIST-3008.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v19.83** · Ctrl+F5 · Enter=sem · Pedir/Forçada · Fechar caixa · Reemitir. **Pendente SOLO:** `BI-META-C-VILA-RAMP`.

---

## 15. Checklist único — lote 31/08 (loja **v20.45**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-TOPBAR-LAYOUT** | ✅ **Live v20.45** | **SIM** (`0110`) |
| 2 | **PDV-TOPBAR-MAIS** | ✅ **Live v20.45** | **SIM** (`0107`) |
| 3 | **PDV-WA-TOPBAR-BREVE** | ✅ **Live v20.45** | **NÃO** |
| 4 | **PDV-PIN-CHAT-TEMPEDIDO** | ✅ **Live v20.45** | **NÃO** |
| 5 | **REPASSE-FUNDO-TROCO** | ✅ **Live v20.45** | **SIM** (`0106`) |

**Status: enviado / Live v20.45.** `producao` @ `18fc7d1`.  
**Rollback:** tag `rollback/pre-lote-checklist-3108-v20.22` @ `75779df` · branch `producao-backup-pre-v2045-lote-checklist-20260831` · `docs/ROLLBACK-LOTE-CHECKLIST-3108.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v20.45** · Ctrl+F5. **Fora ainda:** `WA-ATEND-QR` · `BI-META-C-VILA-RAMP`.

---

## 16. Checklist único — lote 31/08b (loja **v20.49**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-WA-COR** | ✅ **Live v20.49** | **NÃO** |
| 2 | **REPASSE-ARREDONDA-COFRE** | ✅ **Live v20.49** | **NÃO** |

**Status: enviado / Live v20.49.** `producao` @ `31941b8`.  
**Rollback:** tag `rollback/pre-lote-checklist-3108b-v20.45` @ `18fc7d1` · branch `producao-backup-pre-v2049-lote-checklist-20260831` · `docs/ROLLBACK-LOTE-CHECKLIST-3108b.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v20.49** · Ctrl+F5. **Fora ainda:** `WA-ATEND-QR` · `BI-META-C-VILA-RAMP`.

---

## 17. Checklist único — lote 01/09 (`deploy/prep-checklist-0109` · alvo loja **v20.56**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-ENTREGA-F3** | ✅ **Live v20.56** · prova **68/68** | **NÃO** |
| 2 | **BI-DEVOL-DIA** | ✅ **Live v20.56** | **NÃO** |
| 3 | **ENT-VIA-DIN-SEM-MAQ** | ✅ **Live v20.56** · prova **49/49** | **NÃO** |

**Status: enviado / Live v20.56.** `producao` @ `d30c5ca`.  
**Rollback:** tag `rollback/pre-lote-checklist-0109-v20.49` @ `31941b8` · branch `producao-backup-pre-v2056-lote-checklist-20260901` · `docs/ROLLBACK-LOTE-CHECKLIST-0109.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v20.56** · Ctrl+F5. **Fora:** `WA-ATEND-QR` · `WA-FIADO-MSG` · `BI-META-C-VILA-RAMP`.

---

## 18. Checklist único — lote 01/09c (`deploy/prep-checklist-0109c` · alvo loja **v20.58**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **BI-DEVOL-PLANILHA** | ✅ **Live v20.58** · prova **28/28** | **NÃO** |

**Status: enviado / Live v20.58.** `producao` @ `751c0d4`.  
**Rollback:** tag `rollback/pre-lote-checklist-0109c-v20.56` @ `d30c5ca` · branch `producao-backup-pre-v2058-lote-checklist-20260901` · `docs/ROLLBACK-LOTE-CHECKLIST-0109c.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v20.58** · Ctrl+F5. **Fora:** `WA-ATEND-QR` · `WA-FIADO-MSG` · `BI-META-C-VILA-RAMP`.

---

## 19. Checklist único — lote 03/09 (`deploy/prep-checklist-0309` · loja **v21.84**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PIN-VENDA-10S** | ✅ **Live v21.84** | **NÃO** |
| 2 | **FIADO-VER-RECIBOS** | ✅ **Live v21.84** | **NÃO** |
| 3 | **PDV-OVERLAY-STACK** | ✅ **Live v21.84** | **NÃO** |
| 4 | **VENDAS-LISTA-UX** | ✅ **Live v21.84** | **NÃO** |
| 5 | **F8-HIST-VENDAS** | ✅ **Live v21.84** | **NÃO** |
| 6 | **CAIXA-FIADO-CONF** | ✅ **Live v21.84** | **SIM** `0123` |

**Status: enviado / Live v21.84.** `producao` @ `c165db2`.  
**Rollback:** tag `rollback/pre-lote-checklist-0309-v21.82` @ `527be62` · branch `producao-backup-pre-v2183-lote-checklist-20260903` · `docs/ROLLBACK-LOTE-CHECKLIST-0309.md` · **só** frase+senha.  
**Smoke:** healthz ok · consulta **200** · badge **v21.84** · Ctrl+F5. **Fora:** WhatsApp extra · `CLI-FORM-PDV-LAYOUT` · `CAD-FALLBACK-HIST`.

---

## 20. Checklist único — lote 04/09b (`deploy/prep-checklist-0409` · alvo loja **v21.89**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **LOGIN-BI-FECHADO** + **LOGIN-UI-AGRO** | ✅ **Live v21.89** | **NÃO** |
| 2 | **NF-LISTA-ANDAMENTO** | ✅ **Live v21.89** | **NÃO** |
| 3 | **ETQ-A6-BONUS** | ✅ **Live v21.89** | **NÃO** |
| 4 | **FIADO-LIMITE-LINHA** | ✅ **Live v21.89** | **NÃO** |
| 5 | **PDV-CHAT-POLL-10S** | ✅ **Live v21.89** | **NÃO** |
| 6 | **WA-XFER-PIX-ORC** | ✅ **Live v21.89** | **SIM** `0125` |

**Status: enviado / Live v21.89.** `producao` @ `4910c79`.  
**Rollback:** tag `rollback/pre-lote-checklist-0409-v21.88` @ `329f9b5` · branch `producao-backup-pre-v2189-lote-checklist-20260904` · `docs/ROLLBACK-LOTE-CHECKLIST-0409.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v21.89** · Ctrl+F5. **Fora:** Excel cadastro · WhatsApp extra.

---

## 21. Checklist único — lote 05/09g (`deploy/prep-checklist-0509g` · alvo loja **v21.91**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-ENTREGA-TABELA-FORMA** | ✅ **Live v21.91** | **NÃO** |
| 2 | **REPASSE-ZERO-OK** | ✅ **Live v21.91** | **NÃO** |
| 3 | **PDV-VALE-SALDO-LIVE** | ✅ **Live v21.91** | **NÃO** |
| 4 | **MP-POINT-FINAL-PIN** | ✅ **Live v21.91** | **NÃO** |
| 5 | **PDV-VALE-USADO** | ✅ **Live v21.91** | **NÃO** |
| 6 | **PDV-ORC-LISTA-LIVE** | ✅ **Live v21.91** | **NÃO** |
| 7 | **WA-LISTA-SEM-PISCA** | ✅ **Live v21.91** | **NÃO** |
| 8 | **WA-FACHONA-PRETA** | ✅ **Live v21.91** | **NÃO** |
| 9 | **WA-PIN-COMPOSER** | ✅ **Live v21.91** | **NÃO** |
| 10 | **WA-SAUDACAO-RICH** + **WA-ARQUIVO** | ✅ **Live v21.91** | **SIM** `0126` |

**Status: enviado / Live v21.91.** `producao` @ `319404f`.  
**Rollback:** tag `rollback/pre-lote-checklist-0509g-v21.90` @ `aaff41d` · branch `producao-backup-pre-v2191-lote-checklist-20260905` · `docs/ROLLBACK-LOTE-CHECKLIST-0509g.md` · **só** frase+senha.  
**Smoke:** healthz ok · badge **v21.91** · Ctrl+F5. **Não** ligar ponte Zap.

---

## 22. Checklist único — lote 05/09h (`deploy/prep-checklist-0509h` · alvo loja **v21.93**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **LANC-PIN-TECLADO** | ✅ **Live v21.93** | **NÃO** |
| 2 | **WA-TROCAR-FEED** | ✅ **Live v21.93** | **NÃO** |
| 3 | **WA-TOPBAR-OVERLAY** | ✅ **Live v21.93** | **NÃO** |

**Status: enviado / Live v21.93.** `producao` @ `8884c9c`.  
**Rollback:** tag `rollback/pre-lote-checklist-0509h-v21.92` @ `041e1b5` · branch `producao-backup-pre-v2193-lote-checklist-20260905` · `docs/ROLLBACK-LOTE-CHECKLIST-0509h.md` · **só** frase+senha.  
**Smoke:** Ctrl+F5 · badge **v21.93** · PDV F7 · Lançamentos PIN velho → teclado · Zap balcão 1 barra.  
**Não subiu:** merge `teste` · Excel · resto ponte foto/agenda.

---

## 23. Checklist único — VL-HUB-TAREFAS · ✅ **Live v23.18+**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **VL-HUB-TAREFAS** | ✅ **Live v23.18+** | **SIM** `tarefas.0001` + `0002` |

**Status: enviado / Live.** Ver CHECKPOINT banana.

---

## 24. Checklist único — lote 08/09 (`deploy/prep-checklist-0809` · loja **v23.58**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PIN-ALERT-TECLADO** | ✅ **Live v23.58** · prova **117/117** | **NÃO** |
| 2 | **REL-QUEM-COMPROU** | ✅ **Live v23.58** · prova **67/67** | **NÃO** |
| 3 | **ETQ-COLAR-MV** | ✅ **Live v23.58** · prova **82/82** | **NÃO** |

**Status: enviado / Live v23.58.** `producao` @ `0e0c419`.  
**Rollback:** tag `rollback/pre-checklist-0809-v23.45` @ `1b942c4` · branch `producao-backup-pre-v2358-checklist-20260908` · `docs/ROLLBACK-CHECKLIST-0809.md` · **só** frase+senha.  
**Smoke:** healthz · badge **v23.58** · Ctrl+F5 · PIN teclado · Quem já comprou · Etiquetas colar/ranking.

---

## 25. Checklist único — lote 09/09 · ✅ **Live v23.70**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-ENTREGA-PAGAS-24H** | ✅ Live · **64/64** | **SIM** `0129` |
| 2 | **PDV-ENTREGA-LOJA-SAIDA** | ✅ Live · **12/12** | **NÃO** |
| 3 | **CAIXA-ENTREGA-ADIAR** | ✅ Live · **26/26** | **SIM** `0128` |
| 4 | **TAREFAS-DETALHE-LOTE** | ✅ Live · **90/90** | **NÃO** |
| 5 | **REPASSE-COFRE-PLANO** | ✅ Live · **62/62** | **NÃO** |
| 6 | **REPASSE-GESTAO-SIMPLES** | ✅ Live · **64/64** | **NÃO** |

**Status: ✅ Live v23.70** — `producao` @ `71a169a` · Render `dep-dagsqovlk1mc73a5t8cg`.  
**Antes:** Live **v23.58** @ `0e0c419`. Migrate **0128+0129** OK. **Não** merge `teste`.  
**Rollback:** tag `rollback/pre-checklist-0909-v23.58` · `docs/ROLLBACK-CHECKLIST-0909.md`.  
**Smoke:** Ctrl+F5 · badge **v23.70** · Entregas · Adiar · Tarefas · repasse.

---

## 26. Checklist único — MP-POINT-POLL-RETRY · ✅ **Live v23.73**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **MP-POINT-POLL-RETRY** | ✅ Live · poll **13/13** · PIN **41/41** · tests **16/16** | **NÃO** |

**Status: ✅ Live v23.73** — `producao` @ `c7e6fd2` · Render `dep-dah01b95efls739b0u30`.  
**Antes:** Live **v23.70** @ `71a169a`. Bug **#7423** (502 matava espera Point). **Não** merge `teste`.  
**Rollback:** tag `rollback/pre-mp-point-poll-retry-v23.70` · `docs/ROLLBACK-MP-POINT-POLL-RETRY.md`.  
**Smoke:** Ctrl+F5 · badge **v23.73** · Point: oscilação de rede continua aguardando.

---

## 27. Checklist único — lote 10/09 · ✅ **Live v23.91**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PIN-SSPIN-GLOBAL** | ✅ Live · **197/197** | **NÃO** |
| 2 | **FOTOS-PRODUTO-MOBILE** | ✅ Live · **59/59** | **NÃO** |
| 3 | **PIN-NS-BI** | ✅ Live · **130/130** | **NÃO** |
| 4 | **CLI-DUP-TEL-Z** | ✅ Live · **60/60** | **NÃO** |
| 5 | **NF-FIN-NAO-TEM** | ✅ Live · **15/15** | **NÃO** |
| 6 | **NF-AGUARDA-PRODUTO** | ✅ Live · **6/6** | **NÃO** |

**Status: ✅ Live v23.91** — `producao` @ `22186fb` · Render `dep-dahg41navr4c738vno40`.  
**Antes:** Live **v23.76** @ `056e9a7`. **Não** merge `teste`. Sem migrate.  
**Rollback:** tag `rollback/pre-checklist-1009-v23.76` · `docs/ROLLBACK-CHECKLIST-1009.md`.  
**Smoke:** healthz ok · Ctrl+F5 · badge **v23.91**.

---

## 28. Checklist único — lote 11/09 · ✅ **Live v23.92**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REPASSE-ACUM-EXTRA-BUG** | ✅ Live · path **18/18** | **NÃO** |

**Status: ✅ Live v23.92** — `producao` @ `78098c3` · Render `dep-dai2a3uk1f9s73ep6kvg`.  
**Antes:** Live **v23.91** @ `22186fb`. **Não** merge `teste`. Sem migrate.  
**Rollback:** tag `rollback/pre-checklist-1109-v23.91` · `docs/ROLLBACK-CHECKLIST-1109.md`.  
**Smoke:** Ctrl+F5 · badge **v23.92** · Repasse acumulado ~**254**.

---

## 29. Checklist único — lote 11/09b · ✅ **Live v23.93**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REPASSE-PCT-ZERO** | ✅ Live · path **20/20** · PIN **9973** | **NÃO** |

**Status: ✅ Live v23.93** — `producao` @ `fc34325` · Render `dep-dai36tks728c73c9snm0`.  
**Antes:** Live **v23.92** @ `78098c3`. **Não** merge `teste`. Sem migrate.  
**Rollback:** tag `rollback/pre-checklist-1109b-v23.92` · `docs/ROLLBACK-CHECKLIST-1109b.md`.  
**Smoke:** Ctrl+F5 · badge **v23.93** · Repasse PDV **0%**.

---

## 30. Checklist único — lote 11/09d · ✅ **Live v23.94**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **NF-LOTE-XML** | ✅ Live · path **48/48** · PIN **9973** | **NÃO** |
| 2 | **REPASSE-HIST-OVERLAY** | ✅ Live · hist **19/19** | **NÃO** |
| 3 | **REPASSE-STATUS-FLASH** | ✅ Live · **43/43** · PIN **9973** | **NÃO** |

**Status: ✅ Live v23.94** — `producao` @ `c3e0b1c` · Render `dep-daiji4qjnfac73e9r5dg`.  
**Antes:** Live **v23.93** @ `fc34325`. **Não** merge `teste`. Sem migrate.  
**Rollback:** tag `rollback/pre-checklist-1109d-v23.93` · `docs/ROLLBACK-CHECKLIST-1109d.md`.  
**Smoke:** Ctrl+F5 · badge **v23.94** · NF etapa 4 · Repasse Histórico · TRANSFERINDO.

---

## 31. Checklist único — lote 12/09c · ✅ **Live v23.96**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **WA-PONTE-ULTRA-LEVE** | ✅ Live · **47/47** | **NÃO** |
| 2 | **WA-APP-SEM-PDV** | ✅ Live · **53/53** | **NÃO** |
| 3 | **PDV-RACOES-MARCA-VAZIA** | ✅ Live · **57/57** | **NÃO** |
| 4 | **PDV-CHAT-ENTREGA-DOCK** | ✅ Live · **7/7** | **NÃO** |
| 5 | **PDV-ENT-HORARIO-OPCOES** | ✅ Live · **16/16** | **NÃO** |
| 6 | **PDV-ENT-TROCO-ENTER** | ✅ Live · **6/6** | **NÃO** |
| 7 | **PDV-ENT-OVERLAY-SPLIT** | ✅ Live · lote **61/61** | **SIM** `0130` |
| 8 | **ETQ-LOTE-FILA** | ✅ Live · **78/78** | **NÃO** |
| 9 | **PDV-IMP-SEP-OFF** | ✅ Live | **NÃO** |
| 10 | **PDV-IMP-PIN-ANTES** | ✅ Live | **NÃO** |
| 11 | **PDV-ENT-CARD-LATERAL** | ✅ **Live v23.96** · **51/51** | **NÃO** |
| 12 | **PDV-ENT-ALERTA-POR-ID** | ✅ **Live v23.96** · **51/51** | **NÃO** |
| 13 | **PDV-ENT-MUDAR-LOJA** | ✅ **Live v23.96** · **39/39** | **SIM** `0131` |

**Status: ✅ Live v23.96** — `#11`–`#13`. Antes: Live **v23.95** @ `8faa4c1`.  
**Rollback:** tag `rollback/pre-checklist-1209c-v23.95` · `docs/ROLLBACK-CHECKLIST-1209c.md`.

---

## 33. Checklist único — lote 14/09 (`deploy/prep-checklist-1409` · alvo loja **v25.20**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 18 | **NF-PIN-EXIGE-FIN** | 🟢 PREP · **9/9** | **NÃO** |
| 19 | **CP-BAIXA-DESC** | 🟢 PREP · **12/12** | **NÃO** |
| 20 | **PDV-TABELA-PRINT-FORMA** | 🟢 PREP · **17/17** | **NÃO** |
| 21 | **PDV-CONFIRM-QUITADO-TROCAR** | 🟢 PREP · **31/31** | **NÃO** |
| 22 | **PDV-FINAL-TIMEOUT-UI** | 🟢 PREP · **13/13** | **NÃO** |
| 23 | Zap PDV lento | ✅ já Live | — |
| 24 | **PDV-PRECO-FORMA-DIN** | 🟢 PREP · **15/15** | **NÃO** |
| 25 | **CAIXA-ABERTURA-MILHAR** | 🟢 PREP · **14/14** | **NÃO** |
| 26 | **PIN-VENDA-45S** | 🟢 PREP · **17/17** · pin **79** | **NÃO** |
| — | **PDV-ENTREGAS-MODAL-BODY** | 🟢 PREP | **NÃO** |
| — | **PDV-FECHAR-CTA-QUITADO** | 🟢 PREP · **60/60** | **NÃO** |
| — | **PDV-ORC-IMPRIMIR** | 🟢 PREP | **NÃO** |

**Status: 🟢 PREP pronto · aguarda senha.** Base loja **v23.99** @ `a43340a`.  
**Rollback:** tag `rollback/pre-checklist-1409-v23.99` · `docs/ROLLBACK-CHECKLIST-1409.md`.  
**Não** merge `teste`. Lojas abertas → deploy só com pausa + frase + senha.

---

## 34. Checklist único — lote 30/09 (`deploy/prep-checklist-3009` · alvo loja **v25.75**)

16 pacotes do checklist. **Não** inclui a unificação de fichas (dado já feito na loja). **Não** merge `teste`.

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1–2 | Limite no fiado · corrigir o nome | 🟢 PREP · **13/13** | **NÃO** |
| 3 | Cartão da entrega no dia anterior | 🟢 PREP · **68/68** | **SIM** `0134`+`0135` |
| 4 | Dia da entrega | 🟢 PREP · **40/40** | **SIM** `0133` |
| 5 | Excel de clientes + valor do mês | 🟢 PREP · **42/42** | **NÃO** |
| 6 | PIN no Point | 🟢 PREP · **14/14** | **NÃO** |
| 7 | Código na nota | 🟢 PREP · **24/24** | **NÃO** |
| 8 | Cofrinho no fechar | 🟢 PREP · **15/15** · cofrinho **39/39** | **NÃO** |
| 9 | Ver a outra loja | 🟢 PREP · no **40/40** | **NÃO** |
| 10 | PIN na Gestão | 🟢 PREP · **43/43** | **NÃO** |
| 12 | Limite no card do PDV | 🟢 PREP · **39/39** | **NÃO** |
| 13 | Busca do PDV | 🟢 PREP · **30/30** | **NÃO** |
| 14 | Nome no carrinho | 🟢 PREP · **34/34** | **NÃO** |
| 15 | Ordem e Zap no fiado | 🟢 PREP · **59/59** | **NÃO** |
| 16 | Logos do Dispenser | 🟢 PREP · **27/27** | **NÃO** |

**Status: 🟢 PREP · aguarda pausa + frase + senha.** Loja ainda **v25.36** @ `c8b78d80`.  
**Rollback:** tag `rollback/pre-checklist-3009-v25.36` · `docs/ROLLBACK-CHECKLIST-3009.md`.

---

## 36. Checklist único — Dispenser PIN do descanso (30/09)

A impressão da folha **já está na loja (v25.77)**. O §35 **já está na loja (v25.75)**. O que falta, e o **único** que entra no próximo envio:

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **DSP-PIN-DESCANSO** | **19/19** | **NÃO** |

**O quê:** no Dispenser, depois de um tempo parado, o cartão do PIN cobre a tela e o OK funciona.  
**Não mexe:** PDV, caixa, venda, fiado, nota, financeiro.  
**Status: ✅ Live v25.78** — `producao` @ `4e4a1244`. **Não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-dsp-pin-descanso-v25.77` · `docs/ROLLBACK-DSP-PIN-DESCANSO.md` · **só** frase+senha.

---

## 37. Checklist único — Dispenser fundo branco na impressão (30/09)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **DSP-PRINT-BRANCO** | **20/20** | **NÃO** |

**O quê:** logo, animal e foto de ingredientes saem com o fundo da prévia, não pretos.  
**Não mexe:** PDV, caixa, venda, fiado, nota, financeiro.  
**Status: ✅ Live v25.79** — `producao` @ `072ff56e` · Render `dep-daumndjm8hqs738qeci0`. **Não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-dsp-print-branco-v25.78` · `docs/ROLLBACK-DSP-PRINT-BRANCO.md` · **só** frase+senha.

---

## 38. Checklist único — etiqueta da nota só com o nome do cadastro (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **NF-ETQ-NOME-CADASTRO** | **14/14** · térmica **39/39** | **NÃO** |

**O quê:** na etapa 6 da entrada de nota, a etiqueta imprime o nome do cadastro. Não cola `(vinculo_c_prod)` nem `(ean_pg)`, e não repete a cada gravação. Parêntese de verdade (500 ml) fica.  
**Não mexe:** PDV, caixa, venda, fiado, financeiro.  
**Status: ✅ Live v25.80** — `producao` @ `780015dd` · Render `dep-dautkfrm8hqs7393o53g`. **Não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-nf-etq-nome-cadastro-v25.79` · `docs/ROLLBACK-NF-ETQ-NOME-CADASTRO.md` · **só** frase+senha.

---

## 39. Checklist único — etiqueta da nota com código GM (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **NF-ETQ-CODIGO-GM** | **21/21** · térmica **39/39** | **NÃO** |

**O quê:** na etapa 6 da entrada de nota, a etiqueta usava `cProd` do XML (código da nota). Agora usa **código GM** do vínculo (`codigo_nfe` / `codigo_gm`; fallback `produto_id` ERP). EAN prioriza cadastro quando existir.  
**Não mexe:** PDV, caixa, venda, fiado, financeiro.  
**Status: ✅ Live v25.81** — `producao` @ `6c64ddaa` · **não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-nf-etq-codigo-gm-v25.80` · `docs/ROLLBACK-NF-ETQ-CODIGO-GM.md` · **só** frase+senha.

---

## 40. Checklist único — Excel clientes: média fiado por mês (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **CLIENTE-MEDIA-FIADO-MES** | `verify_cliente_planilha_path.py` (média mensal + contratos) | **NÃO** |

**O quê:** na planilha **Excel ↓** de `/clientes/`, a coluna passa a **Média fiado/mês (3 meses)** = soma do fiado no mês atual + 2 anteriores, **÷ 3** (mês sem compra = zero). Antes era média **por compra**. Janela de dados = 3 meses calendário (desde o dia 1 do mês mais antigo).  
**Não mexe:** PDV, caixa, limite fiado na loja (só o número exportado na coluna cinza).  
**Status: ✅ Live v25.82** — `producao` @ `3b33d4ac` · **não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-cliente-media-fiado-mes-v25.81` · `docs/ROLLBACK-CLIENTE-MEDIA-FIADO-MES.md` · **só** frase+senha.

---

## 42. Checklist único — Excel clientes grava todos os limites (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **CLIENTE-XLSX-LIMITE-TODOS** | import **401/401** limites · fiado em aberto **não** grava | **NÃO** |

**O quê:** Excel ↑ em `/clientes/` só gravava as **primeiras 400** alterações. Quem ficava depois continuava com limite **0** e o PDV mostrava **R$ 5.000**. Agora grava **todas**. **0** no cadastro = padrão R$ 5.000 no PDV; **0,01** bloqueia. Coluna **Fiado em aberto** continua cinza (não altera dívida).  
**Não mexe:** saldo fiado, títulos, PDV, caixa.  
**Status: ✅ Live v25.84** — `producao` @ `a294eb3b` · **não** foi merge do `teste`.  
**Rollback:** tag `rollback/pre-cliente-xlsx-limite-todos-v25.82` · `docs/ROLLBACK-CLIENTE-XLSX-LIMITE-TODOS.md` · **só** frase+senha.

---

## 41. Checklist único — cron RH envio CP (Render exit 1) (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **RH-CRON-ENVIO-RENDER** | `verify_rh_envio_cp_automatico_path.py` **20/20** | **NÃO** |

**O quê:** cron **`agro-rh-envio-cp-automatico`**: salário R$ 0 → `pulados_salario_zero`, **exit 0**; erros reais no log.  
**Status: ✅ Live v25.85** — cherry com WhatsApp vazio · **não** merge do `teste`.  
**Rollback:** `docs/ROLLBACK-DEPLOY-V2585-RH-WHATSAPP.md` · tag `rollback/pre-deploy-v2584-live-20261001` · **só** frase+senha.

---

## 43. Checklist único — Excel clientes: WhatsApp vazio apaga (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **CLIENTE-XLSX-WHATSAPP-VAZIO** | `verify_cliente_planilha_path.py` **57/57** | **NÃO** |

**O quê:** Excel ↑ `/clientes/`: **WhatsApp vazio** apaga o número (demais colunas: vazio = não altera).  
**Status: ✅ Live v25.85** — cherry · **não** merge do `teste`.  
**Rollback:** `docs/ROLLBACK-DEPLOY-V2585-RH-WHATSAPP.md` · tag `rollback/pre-deploy-v2584-live-20261001` · **só** frase+senha.

---

## 44. Checklist único — etiquetas barras laser 1D (01/10)

| # | Pacote | Prova | Migrate |
| - | ------ | ----- | ------- |
| 1 | **ETQ-BARCODE-LASER** | `verify_etiquetas_termica_path.js` **44/44** | **NÃO** |

**O quê:** etiquetas térmicas (entrada NF, fila, cadastro): barras **mais grossas**, quiet zone GS1, SVG **sem encolher** no flex; core cache **v=25**.  
**Não mexe:** PDV, caixa, financeiro, cadastro além do JS de etiqueta.  
**Status: ✅ Live v25.86** — `producao` @ `c2a95d73` · cherry **`9453a951`** · **não** merge do `teste`.  
**Rollback:** tag `rollback/pre-etq-barcode-laser-v25.85` · `docs/ROLLBACK-ETQ-BARCODE-LASER.md` · **só** frase+senha.

---

## 45. Checklist único — lote 03/10 · ✅ **Live v25.99**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1–7 | ETQ-EAN · PDV-EDIT · BUG-28 · BUG-32 · ETQ-53X30 · PEDIR-ETQ53 · BIP-30 | ✅ **Live v25.99** | **NÃO** |

**Status:** ✅ enviado / Live **v25.99** — `producao` @ `55f8fe79`. **Não** merge `teste`.  
**Rollback:** tag `rollback/pre-checklist-0310-v25.86` · `docs/ROLLBACK-LOTE-CHECKLIST-0310.md`.

---

## 46. Checklist único — lote 03/10b (`deploy/prep-checklist-0310b` · alvo loja **v26.00**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-53-UX** | 🟢 **PREP pronto** · **29/29** + smoke **16/16** | **NÃO** |
| 2 | **CLIENTE-NOVO-LIMITE-001** | 🟢 **PREP pronto** · **10/10** | **SIM** `0136` |

**O quê:** (1) botão **53×30 mm** + preview/presets na tela de etiquetas. (2) cadastro novo = limite fiado **0,01** (bloqueia até subir); cliente antigo com **0** continua R$ 5.000.  
**Não mexe:** finalizar venda, caixa, Point, NFC-e.  
**Branch PREP:** `deploy/prep-checklist-0310b` · tip `51a62353` · base Live **v25.99** @ `55f8fe79`.  
**Rollback:** tag `rollback/pre-checklist-0310b-v25.99` · `docs/ROLLBACK-CHECKLIST-0310b.md` · **só** frase+senha.  
**Status:** ✅ Live **v26.00**.  

---

## 51. CHECKLIST ÚNICO — ETQ-53-QUOTA · ✅ Live v26.02

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-53-QUOTA** | ✅ **Live v26.02** · **34/34** + smoke **22/22** | **NÃO** |

**Rollback:** tag `rollback/pre-etq-53-quota-v26.00` · `docs/ROLLBACK-ETQ-53-QUOTA.md` · **só** frase+senha.

---

## 53. CHECKLIST ÚNICO — PDV-FIADO-LIMITE-REFRESH · ✅ Live v26.05

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-FIADO-LIMITE-REFRESH** | ✅ **Live v26.05** · `producao` @ `829e4475` · prova **39/39** | **NÃO** |

**Rollback:** tag `rollback/pre-pdv-fiado-limite-refresh-v26.02` · `docs/ROLLBACK-PDV-FIADO-LIMITE-REFRESH.md` · **só** frase+senha.

---

## 54. CHECKLIST ÚNICO — CREDITO-SCORE-SHADOW · ✅ **Live v26.07**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CREDITO-SCORE-SHADOW** | ✅ **Live v26.07** · `producao` @ `d6c19c84` · prova **93/93** | **SIM** `0137` |

**Rollback:** tag `rollback/pre-credito-score-shadow-v26.05` @ `41a6fdea` · `docs/ROLLBACK-CREDITO-SCORE-SHADOW.md` · **só** frase+senha.  
**Flag:** **ON** no Render (env).  

---

## 58. CHECKLIST ÚNICO — ETQ-PRINT-ELGIN-MAP · 🟢 PREP v26.40 · aguarda senha

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-PRINT-ELGIN-MAP** | 🟢 **no PREP** · full **74/74** | **NÃO** |

**Branch PREP:** `deploy/prep-etq-print-elgin-map` · base Live **v26.35** @ `c517af0a`.  
**Prova:** full **74/74** · print **40→Elgin 40x40** · **50→Elgin 50x30** · **PREP_FAILS=0**.  
**Doc:** `docs/DEPLOY-PREP-ETQ-PRINT-ELGIN-MAP.md` · rollback `docs/ROLLBACK-ETQ-PRINT-ELGIN-MAP.md`.  
**Na senha:** `reset --hard origin/deploy/prep-etq-print-elgin-map` → push `producao`. **Não** merge `teste`.

---

## 57. Checklist único — lote 05/10c · ✅ **Live v26.35**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-PEDIR-PARCIAL-RESTO** | ✅ **Live v26.35** · **38/38** + smoke **36/36** | **NÃO** |
| 2 | **PDV-PEDIR-PRONTO-TRANSF** | ✅ **Live v26.35** · **42/42** | **NÃO** |
| 3 | **META-MODO-AGORA** | ✅ **Live v26.35** · **125/125** | **NÃO** |
| 4 | **CREDITO-SCORE-XLSX-COLS** | ✅ **Live v26.35** · **86/86** | **NÃO** |
| 5 | **ETQ-PRESET-ESPELHO** | ✅ **Live v26.35** · **40/40** + smoke **24/24** | **NÃO** |
| 6 | **ETQ-PRINT-DIRETO** | ✅ **Live v26.35** · **68/68** | **NÃO** |
| 7 | **PDV-PEDIR-PRINT-3** | ✅ **Live v26.35** · **37/37** + smoke **23/23** | **NÃO** |

**Status:** ✅ enviado / Live **v26.35** — `producao` @ `c517af0a` · Render `dep-db201js9v7es73fuo7sg`. **Não** merge `teste`.  
**Rollback:** tag `rollback/pre-checklist-0510c-v26.08` · `docs/ROLLBACK-CHECKLIST-0510c.md` · **só** frase+senha.  
**Smoke:** healthz ok · Ctrl+F5 · badge **v26.35**.

---

## 60. Checklist único — lote 07/10 · ✅ **Live v26.53** · 07/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-PONTE-TOPBAR-BIP** | ✅ **Live v26.53** · **23/23** + smoke **13/13** | **NÃO** |
| 2 | **FIADO-LOJA-COMPRA** | ✅ **Live v26.53** · **39/39** | **SIM** 0139 |

**Live:** producao @ `1f127019` · Render `dep-db3350eq1p3s73f1mvig`.  
**Rollback:** tag `rollback/pre-checklist-0710-v26.46` @ `68ef04ce` · `docs/ROLLBACK-CHECKLIST-0710.md` · **só** frase+senha.

---

## 63. Checklist único — lote 07/10b · ✅ **Live v26.56** · 07/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **BUG34-DEVOL-FRETE** | ✅ **Live v26.56** · **42/42** | **NÃO** |
| 2 | **FIADO-CUPOM-SALDO-MISTO** | ✅ **Live v26.56** · **34/34** + **48/48** | **NÃO** |

**Live:** producao @ `471a11a9` · Render `dep-db35p995efls73cmb2fg`.  
**Rollback:** tag `rollback/pre-checklist-0710b-v26.53` @ `32198975` · `docs/ROLLBACK-CHECKLIST-0710b.md` · **só** frase+senha.

---

---

## 67. Checklist único — lote 07/10c · ✅ **Live v26.60** · 07/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **BUG31-CB-TABELA** | ✅ **Live v26.60** · **38/38** + JS **6/6** | **NÃO** |
| 2 | **ETQ-PRESET-NF-MEM** | ✅ **Live v26.60** · **51/51** + sync **26/26** | **NÃO** |
| 3 | **NF-SEM-NUMERO** | ✅ **Live v26.60** · **16/16** | **NÃO** |
| 4 | **CP-CONTAS-LOJA-PG** | ✅ **Live v26.60** · **49/49** | **SIM** 0140 |

**Live:** producao @ `10b40523` · Render `dep-db3b287f3r2c738k1eig`.  
**Rollback:** tag `rollback/pre-checklist-0710c-v26.56` @ `d08617b0` · `docs/ROLLBACK-CHECKLIST-0710c.md` · **só** frase+senha.

---

## 68. Checklist único — lote 08/10 (deploy/prep-checklist-0810 · alvo loja **v26.62**)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CREDITO-SCORE-TRAVAS-V12** | 🟢 **PREP** · **101/101** + xlsx **90/90** + lab **34/34** | **NÃO** |
| 2 | **PDV-BALANCA-ETQ-PLU** | 🟢 **PREP** · **27/27** + unit **5/5** | **NÃO** |

**Branch PREP:** deploy/prep-checklist-0810 · tip 09b8ea61 · base Live **v26.60** @ e4206bbf.  
**Rollback:** tag rollback/pre-checklist-0810-v26.60 · docs/ROLLBACK-CHECKLIST-0810.md · **só** frase+senha.  
**Na senha:** pausar vendas · tip PREP → producao → Ctrl+F5 · badge **v26.62**. **Não** merge teste. **Não** usar deploy/prep-credito-v12.

---

## 69. Checklist único — lote 08/10b · ✅ **Live v26.66** · 08/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CREDITO-SCORE-TRAVAS-V12** | ✅ **Live v26.66** · **101/101** + xlsx **90/90** + lab **34/34** | **NÃO** |
| 2 | **PDV-BALANCA-ETQ-PLU** | ✅ **Live v26.66** · **27/27** | **NÃO** |
| 3 | **META-LOJAS** | ✅ **Live v26.66** · **154/154** | **NÃO** |
| 4 | **REL-HORA** | ✅ **Live v26.66** · **67/67** | **NÃO** |

**Live:** producao @ `1fbe1a8e` · Render `dep-db3otbk9v7es73aj86c0`.  
**Rollback:** tag `rollback/pre-checklist-0810b-v26.60` @ `e4206bbf` · `docs/ROLLBACK-CHECKLIST-0810b.md` · **só** frase+senha.

---

## 70. Checklist único — REL-HORA-ROTULO · 🟢 pronto para envio · 08/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REL-HORA-ROTULO** | 🟢 **pronto para envio à produção** · path **85/85** · unit **7/7** | **NÃO** |

**O quê:** no hora a hora, o cartão grande diz **Média do dia** ou **Total do período**. Loja **v26.66** ainda mostra **TOTAL**.  
**Não entra:** resto do `teste`. **Só** frase + senha.

---

## 71. Checklist único — lote 08/10c · ✅ **Live v26.70** · 08/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REL-HORA-ROTULO** | ✅ **Live v26.70** · **85/85** | **NÃO** |
| 2 | **PDV-BALANCA-ETQ-ENTER** | ✅ **Live v26.70** · **35/35** | **NÃO** |
| 3 | **CREDITO-LIMITE-REVISAO** | ✅ **Live v26.70** · **38/38** | **SIM** 0141 |

**Live:** producao @ `3d8b95c7` · Render `dep-db3ppemgekts73e01ed0`.  
**Rollback:** tag `rollback/pre-checklist-0810c-v26.66` @ `f29d3f8e` · `docs/ROLLBACK-CHECKLIST-0810c.md` · **só** frase+senha.

---

## 72. Checklist único — PDV-BALANCA-AGRO-PG · ✅ **Live v26.71** · 09/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-BALANCA-AGRO-PG** | ✅ **Live v26.71** · bip OK | **NÃO** |

**Live:** `producao` @ `2eab76c1`. Preço etiqueta: ver §73.

---

## 73. Checklist único — PDV-BALANCA-PRECO-ETQ · 🟢 PREP aguarda senha · 09/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PDV-BALANCA-PRECO-ETQ** | 🟢 **PREP pronto — aguarda senha** · **52/52** | **NÃO** |

**Branch PREP:** `deploy/prep-pdv-balanca-agro-pg` · alvo **v26.72**.  
**Na senha:** `reset --hard origin/deploy/prep-pdv-balanca-agro-pg` → push `producao` · **Ctrl+F5**.  
**Smoke:** `2001000004812` → carrinho **R$ 4,81** (não 9,40).

---

## 74. Checklist único — lote 09/10f · ✅ **Live v26.76** · 09/10

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-EAN-LOJA-DV** (+ gerador 230 PG) | ✅ **Live v26.76** | **NÃO** |
| 2 | **PDV-VALOR-RS-MODAL** | ✅ **Live v26.76** | **NÃO** |

**Live:** `producao` @ `896327e9`.  
**Rollback:** tag `rollback/pre-checklist-0910f-v26.74` @ `61c164b1` · backup `producao-backup-pre-v2676-checklist-0910f`.

---

## 75. Checklist único — lote 09/10h · 🟢 PREP aguarda senha · alvo **v26.78**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-BIP-230-VARIANTES** | 🟢 **pronto para envio** | **NÃO** |
| 2 | **CADASTRO-CB-230-MAX-NCM** | 🟢 **pronto para envio** | **NÃO** |
| 3 | **PDV-VALOR-RS-KG** | 🟢 **pronto para envio** | **NÃO** |

**Prova:** bip **10/10** · gerador **19/19** · etq **74/74** · valor-rs **46/46** · **PREP_FAILS=0**.  
**PREP:** `deploy/prep-checklist-0910h` · base Live **v26.76** @ `52da69c2`.  
**Na senha:** `./scripts/cutover_loja_checklist_0910h.sh --exec` · `docs/DEPLOY-PREP-CHECKLIST-0910h.md`.  
**Rollback:** tag `rollback/pre-checklist-0910h-v26.76` · backup `producao-backup-pre-v2678-checklist-0910h`.

---

## 76. Checklist único — lote **11/10k** · 🟢 PREP **v27.03** · aguarda senha

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **SISTAPP-PWA-AJUSTE** | 🟢 PREP pronto | **NÃO** |
| 2 | **META-POR-LOJA** | 🟢 PREP pronto | **SIM** `0144` |
| 3 | **META-ZAP-ENXUTO** | 🟢 PREP pronto | **NÃO** |

**Live antes:** **v27.00** @ `14f5cad7`.  
**PREP:** `deploy/prep-checklist-1110k` · alvo **v27.03**.  
**Prova:** `verify_vendas_lojas_pwa_install.py` **25/25** · META core (`verify_meta_mostruario_path`).  
**Na senha (vendas pausadas):** `AGRO_LOJA_FRASE` + `AGRO_LOJA_SENHA` → `./scripts/cutover_loja_checklist_1110k.sh --exec` → Render Shell `./scripts/post_deploy_checklist_1110k.sh`.  
**Rollback:** tag `rollback/pre-checklist-1110k-v27.00` · `docs/ROLLBACK-CHECKLIST-1110k.md`.  
**Não toca:** PDV · caixa · busca 230.

---

## 77. Checklist único — **12/10n** · ✅ Live **v27.09** (itens 1+2) · MED pendente

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **ETQ-MOBILE-POLISH** | ✅ **Live v27.09** | **NÃO** |
| 2 | **CREDITO-REVISAR-LIMITE** | ✅ **Live v27.09** | **NÃO** |
| 3 | **MED-CLASSIFICACAO-SISVALE** | 🟡 pendente (`deploy/prep-checklist-1210n`) | **NÃO** |

**Live:** `producao` @ `f6a4fa31` · backup `producao-backup-pre-v2709-checklist-1210n-etq-cred`.  
**Rollback 1+2:** `rollback/pre-checklist-1210n-v27.06-b539` → `b539c712`.  
**Ctrl+F5:** GM etiquetas mobile · `/fiado/analise-credito/revisar-limites/`.

---

## 78. Checklist único — **12/10p** · ✅ Live **v27.11** (itens 1+2) · item 3 pendente

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CADASTRO-AGRO-VN-FANTASMA** | ✅ **Live v27.11** | **NÃO** |
| 2 | **MED-CLASSIFICACAO-SISVALE** | ✅ **Live v27.11** | **NÃO** |
| 3 | **CLIENTE-LISTA-DESC-PDV** | 🟡 pendente (`deploy/prep-checklist-1210p`) | **SIM** `0145` |

**Live:** `producao` @ `4f122337` · backup `producao-backup-pre-v2711-checklist-1210p-vn-med`.  
**Rollback 1+2:** `rollback/pre-checklist-1210p-v27.09-f6a4` → `f6a4fa31`.  
**Shell:** `limpar_overlays_agro_vn_fantasma` · Ctrl+F5 cadastro ERP medicamentos.

---

## 79. Checklist único — hotfix **GESTAO-MED-MODAL-GV** · ✅ Live **v27.12**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **GESTAO-MED-MODAL-GV** | ✅ **Live v27.12** | **NÃO** |

**Live:** `producao` @ `ac38739e` · backup `producao-backup-pre-v2712-hf-gestao-med-modal-gv`.  
**Rollback:** `rollback/pre-hf-gestao-med-modal-gv-v2711` → `4f122337`.  
**Ctrl+F5:** `/produtos/gestao/` · modal cadastro ERP medicamentos.

---

## 80. Checklist único — **CADASTRO-BUSCA-GM-PDV** hotfix · ✅ Live **v27.14.2**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CADASTRO-BUSCA-GM-PDV** (hotfix 27.14.2) | ✅ **Live v27.14.2** | **NÃO** |

**Live:** `producao` @ `0a37a031` · backup `producao-backup-pre-v27142-busca-gm-pdv`.  
**Rollback:** `rollback/pre-busca-gm-pdv-v2713` → `904a6031`.  
**Conferir:** Ctrl+F5 · Cadastro `GM0037-1` · `ibiuna 5kg`. (Busca evoluiu para **v27.14.4** na loja.)

---

## 81. Checklist único — **MED-SUBCATEGORIA-DICAS** · ✅ Live **v27.15**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **MED-SUBCATEGORIA-DICAS** | ✅ **Live v27.15** | **NÃO** |

**Live:** `producao` @ `ada10a36` · backup `producao-backup-pre-v2715-med-sub-dicas`.  
**Rollback:** `rollback/pre-med-sub-v27144` → `dc357d31`.  
**Conferir:** Ctrl+F5 · medicamento com dicas · ração sem dicas.

---

## 82. Checklist único — **14/10d** itens **1+2** · ✅ Live **v27.17**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **PLANILHA-MED-ID-HOTFIX** | ✅ **Live v27.17** | **NÃO** |
| 2 | **ETQ-FILA-MODAL-QTD** | ✅ **Live v27.17** | **NÃO** |
| 3 | **ETQ-MOBILE-BIP** | ✅ **Live v27.16** | **NÃO** |

**Live:** `producao` @ `39337d12` · backup `producao-backup-pre-v2717-checklist-1410d`.  
**Rollback:** `rollback/pre-1410d-v2716` → `78a867a0`.  
**Conferir:** planilha Med reimport · etiquetas PC Ctrl+F5.

---

## 83. Checklist único — **15/10 + 15/10b** · ✅ Live **v27.20** (base v27.19 @ `355ed0d9`)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CAIXA-FECHAR-PERF** | ✅ **Live** | **NÃO** |
| 2 | **CREDITO-DESBLOQUEIO-LAB** | ✅ **Live** | **NÃO** |

**Live:** `producao` @ **`2721cec2`** (v27.20).  
**Rollback total:** `rollback/pre-v2718-caixa-credito` → `9f18d10f`.

---

## 84. Checklist único — **15/10a** · ✅ Live **v27.20**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CLIENTE-LISTA-DESC-PDV** | ✅ **Live** | **SIM** `0145` |

**Live:** tip **`2721cec2`**.

---

## 85. Checklist único — **16/10** · ✅ Live **v27.21**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **CAIXA-FECHAR-PERF-2** | ✅ **Live** | **NÃO** |

**Live:** `producao` @ **`56b60ea9`**.  
**Rollback:** `rollback/pre-v2720-caixa-perf2` → `2721cec2`.  
**Smoke:** Ctrl+F5 · Caixa **Vila** → **Fechar caixa**.

---

## 86. Checklist único — **16/10e** · ✅ Live **v27.24**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **CADASTRO-PALAVRAS-REABRE** | ✅ **Live** | **NÃO** | **42/42** |

**Live:** `producao` @ **`d0df4700`**.  
**Revert:** `git push origin rollback/pre-v2723-cadastro-palavras-reabre:producao` → **v27.23** @ `37ad1354`.  
**Smoke:** Cadastro → produto **não med** → aba **2. Busca** → salvar → reabrir.

---

## 87. Checklist único — **16/10f** · ✅ Live **v27.25**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **CADASTRO-PALAVRAS-PDV** | ✅ **Live** | **NÃO** | **48/48** + **5/5** |

**Live:** `producao` @ **`b60a3f5b`**.  
**Revert:** `git push origin rollback/pre-v2724-cadastro-palavras-pdv:producao` → **v27.24** @ `d0df4700`.  
**Smoke:** Cadastro apelidos → PDV busca **2 tempo**.

---

## 88. CHECKLIST ÚNICO — **18/10e** · ✅ **Live v27.26.5**

**Loja git:** `producao` @ **`5e16d701`**.

---

## 89. CHECKLIST ÚNICO — **18/10f** · ✅ **Live v27.26.9**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **NFE-55-SEFAZ+DANFE-AGRO** | ✅ **Live** | **SIM 0147** | **59/59** |
| 2 | **CADASTRO-PALAVRAS-PDV-3** | ✅ **Live** | **NÃO** | **56/56** |

**Loja git:** `producao` @ **`18046efd`**. **Shell:** `post_deploy_checklist_1810f_nfe_sefaz_danfe_pdv.sh`.

---

## 99. CHECKLIST ÚNICO — **31/10** · ✅ **Live v27.26.45** · **PDV-WA-SEPARADO**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **PDV-WA-SEPARADO** | ✅ **Live** `1ef48ced` | **NÃO** | **VERIFY_OK 40** |

**Loja no ar:** v27.26.45 @ `1ef48ced`. **Revert:** `git push origin rollback/pre-v272645-3110-pdv-wa-separado:producao` → v27.26.44 @ `925dd0cf`. **Shell:** `./scripts/post_deploy_checklist_3110_pdv_wa_separado.sh`. A rota do orçamento no serviço do Zap ainda não subiu — sem ela o botão Loja grava na Sistvale.

---

## 90. CHECKLIST ÚNICO — **19/10a** · ✅ **Live v27.26.12**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **REL-CAT-SUB-EXCEL** | ✅ **Live** | **NÃO** | verify **30/30** |
| 2 | **NFE-DANFE-ERP-LAYOUT** + **NFE-EMAIL-DEST** | ✅ **Live** | **NÃO** | NF-e **59/59** + unit |

**Loja git:** `producao` @ **`f33ee5cd`**. **Revert:** `rollback/pre-v272612-1910a-checklist` → **v27.26.10** @ **`05a871df`**. **Shell:** `post_deploy_checklist_1910a_nfe_danfe_email_rel.sh`.

---

## 91. CHECKLIST ÚNICO — **19/10b** · ✅ **Live v27.26.13**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **REL-GRUPO-MARGEM-COMP** | ✅ **Live** | **NÃO** | **14/14** + cat/sub **30/30** |

**Loja git:** `producao` @ **`5fee79dc`**. **Revert:** `rollback/pre-v272613-1910b-rel-grupo` → **v27.26.12** @ **`f33ee5cd`**. **Shell:** `post_deploy_checklist_1910b_rel_grupo_margem_comp.sh`.

---

## 92. CHECKLIST ÚNICO — **20/10a** · ✅ **Live v27.26.14**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **REL-EXCEL-PRINT** | ✅ **Live** | **NÃO** | **16/16** + cat/sub **30/30** |

**Loja git:** `producao` @ **`e4c308dd`**. **Revert:** `rollback/pre-v272614-2010a-rel-excel-print` → **v27.26.13** @ **`5fee79dc`**. **Shell:** `post_deploy_checklist_2010a_rel_excel_print.sh`.

---

## 93. CHECKLIST ÚNICO — **20/10b** · ✅ **Live v27.26.15**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **ETQ-NF-SEM-EXATO** | ✅ **Live** | **NÃO** | **VERIFY_OK 30/30** |

**Loja git:** `producao` @ **`93912908`**. **Revert:** `rollback/pre-v272615-2010b-etq-nf-sem-exato` → **v27.26.14** @ **`e4c308dd`**. **Shell:** `post_deploy_checklist_2010b_etq_nf_sem_exato.sh`.

---

## 111. CHECKLIST ÚNICO — **04/11d** · 🟢 **pronto para envio à produção**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-FAIXA-SALARIAL** | 🟢 Pronto | **NÃO** | 22/04 → 07/01 · folha 1.084,29 · **VERIFY_OK 4** |

Cada faixa do histórico pode ter data e valor corrigidos. A folha do mês não recalcula.

**Checkpoint:** `rollback/pre-v272653-0411d-rh-faixa` = v27.26.52 @ `43ee490c`. **Revert:** `git push origin rollback/pre-v272653-0411d-rh-faixa:producao`. **Na senha:** `./scripts/cutover_loja_checklist_0411d_rh_faixa.sh` depois `--exec`. Shell: `./scripts/post_deploy_checklist_0411d_rh_faixa.sh`. Não fazer merge de `teste`.

---

## 110. CHECKLIST ÚNICO — **04/11c** · ✅ **enviado v27.26.52**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-DECIMO-SUGESTAO** | 🟢 Pronto | **SIM** `rh.0009` | 7/1 = 12 avos · **VERIFY_OK 6** |

Sugestão, duas parcelas juntas e ajuste na parcela. Não altera a folha do mês.

**Enviado** `43ee490c`. Até o build, no ar segue v27.26.51 @ `fda8cef1`. **Revert:** `git push origin rollback/pre-v272652-0411c-rh-decimo-sugestao:producao`.

---

## 110. CHECKLIST ÚNICO — vai no próximo envio à loja · 18/11

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **AGENTS-ROTEIRO-BANANA** | ✅ enviado com **CATALOGO-VITRINE** · **v27.26.116** | **NÃO** |

`AGENTS.md` + `banana-roteiro.md` subiram no corte **3011b**. Não muda PDV, caixa, venda nem dado.

---

## 109. CHECKLIST ÚNICO — **04/11b** · ✅ **enviado v27.26.51**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-DECIMO-TERCEIRO** | 🟢 Pronto | **SIM** `rh.0008` | folha 1.084,29 intacta · **VERIFY_OK 5** |

13º na ficha vira conta a pagar. Não altera o líquido do mês.

**Enviado** `fda8cef1`. Até o build, no ar segue v27.26.50 @ `74277aa0`. **Revert:** `git push origin rollback/pre-v272651-0411-rh-decimo:producao`.

---

## 108. CHECKLIST ÚNICO — **03/11c** · ✅ **enviado v27.26.48**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-HOLERITE-VISUAL** | ✅ **enviado** `39b447ad` | **NÃO** | outubro 2.000 / 870 / 1.084,29 · vale curto · **VERIFY_OK 5** |

Visual da impressão. Excel e números da folha permanecem. Sem migrate.

**Checkpoint:** `rollback/pre-v272648-0311c-rh-holerite-visual` = v27.26.47 @ `7c9e5326`. **Revert:** `git push origin rollback/pre-v272648-0311c-rh-holerite-visual:producao`. **Na senha:** `./scripts/cutover_loja_checklist_0311c_rh_holerite_visual.sh` depois `--exec`. Shell: `./scripts/post_deploy_checklist_0311c_rh_holerite_visual.sh`. Não fazer merge de `teste`.

---

## 107. CHECKLIST ÚNICO — **03/11b** · ✅ **enviado v27.26.47**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-FOLHA-IMPRESSAO-EXCEL** | ✅ **enviado** `7c9e5326` | **NÃO** | outubro 2000 / 870 / 1.084,29 intacto · **VERIFY_OK 5** |

Imprimir folha (A4 vertical, duas vias) e Excel da lista com o filtro da tela. Só leitura.

**Checkpoint:** `rollback/pre-v272647-0311b-rh-folha-impressao` = v27.26.46 @ `23bacb6d`. **Revert:** `git push origin rollback/pre-v272647-0311b-rh-folha-impressao:producao`. **Na senha:** `./scripts/cutover_loja_checklist_0311b_rh_folha_impressao.sh` depois `--exec`. Shell: `./scripts/post_deploy_checklist_0311b_rh_folha_impressao.sh`. Não fazer merge de `teste`.

---

## 106. CHECKLIST ÚNICO — **03/11** · ✅ **enviado v27.26.46**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **RH-FOLHA-LINHAS** | ✅ **enviado** `23bacb6d` | **SIM** `rh.0007` no build | 164,52 + 210,23 ficam · pagamento fica · observação fica |

Folha: cada desconto e acréscimo vira uma linha. Totais já lançados são copiados.

**Checkpoint:** `rollback/pre-v272646-0311-rh-folha-linhas` = v27.26.45 @ `1ef48ced`. **Revert:** `git push origin rollback/pre-v272646-0311-rh-folha-linhas:producao`. **Na senha:** `./scripts/cutover_loja_checklist_0311_rh_folha_linhas.sh` depois `--exec`. Shell: `./scripts/post_deploy_checklist_0311_rh_folha_linhas.sh`. Não fazer merge de `teste`.

---

## 105. CHECKLIST ÚNICO — **29/10** · 🟢 **pronto para envio à produção**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **NF-FISCAL-XML** | 🟢 Pronto | **NÃO** | **VERIFY_OK 14** |

Entrada NF atualiza NCM, CSOSN, origem e CFOP de venda a partir do XML. Valor já igual não gera histórico. **Não** está na loja até frase + senha.

---

## 104. CHECKLIST ÚNICO — **27/10** · ✅ **Live v27.26.28** (itens 1, 3 e 4)

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **AJUSTE-CAMERA-BIP** | ✅ **Live** | **NÃO** |
| 3 | **CICLICA-ADMIN-PAINEL** | ✅ **Live** | **NÃO** |
| 4 | **INVENTARIO-PIN-BLOCO** | ✅ **Live** | **SIM** `estoque.0021` |

**Loja git:** `producao` @ **`723f96ce`**. **Shell:** `post_deploy_checklist_2710_ajuste_ciclica_inv.sh`.  
**Revert:** `rollback/pre-v272628-2710-ajuste-ciclica-inv` → **v27.26.27** @ **`91c8ca6a`**.

---

## 103. CHECKLIST ÚNICO — **25/10** · ✅ **Live v27.26.27** (já em `producao`)

| # | Item | Status | Migrate | Prova |
| - | ---- | ------ | ------- | ----- |
| 1 | **NFE-55-FISCAL-PL010f** | ✅ **Live** | **NÃO** | **68/68** |

**Loja git:** `producao` @ **`d9d8a370`**. **Revert:** `producao-backup-pre-v272627-nfe-fiscal` → **`6081553c`**.

---

## 102. CHECKLIST ÚNICO — **24/10** · ✅ **Live v27.26.26**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **CADASTRO-BUSCA-PALAVRAS** | ✅ **Live** | **NÃO** | **60/60** |
| 2 | **CP-EXPORT-LISTA** | ✅ **Live** | **NÃO** | verify export |
| 3 | **PDV gaveta busca** | ✅ **Live** | **NÃO** | nome largo |

**Loja git:** `producao` @ **`6081553c`**. Sem migrate.  
**Revert:** `rollback/pre-v272626-2410-cp-busca` → **v27.26.23** @ **`d37449e6`**.

---

## 101. CHECKLIST ÚNICO — **23/10b** · ✅ **Live v27.26.23**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **PDV-RAPIDOS Home** | ✅ **Live** | **NÃO** | **35/35** |

**Loja git:** `producao` @ **`d37449e6`**. Sem migrate nova.  
**Revert:** `rollback/pre-v272623-2310b-pdv-rapidos-home` → **v27.26.22** @ **`c8695c5d`**.

---

## 100. CHECKLIST ÚNICO — **23/10** · ✅ **Live v27.26.22**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **PDV-RAPIDOS** | ✅ **Live** | **SIM** `0150`+`0151` | **34/34** |

**Loja git:** `producao` @ **`c8695c5d`**. **Shell:** `post_deploy_checklist_2310_pdv_rapidos.sh`.  
**Revert:** `rollback/pre-v272622-2310-pdv-rapidos` → **v27.26.21** @ **`b70a67b9`**.

---

## 99. CHECKLIST ÚNICO — **22/10** · ✅ **Live v27.26.21**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **DFE-VILA-BUSCAR** | ✅ **Live** | **NÃO** | multi-CNPJ · NSU 656 |

**Loja git:** `producao` @ **`b70a67b9`**. **Shell:** `post_deploy_checklist_2210_dfe_vila_buscar.sh` (sem migrate).  
**Revert:** `rollback/pre-v272621-2210-dfe-vila-buscar` → **v27.26.20** @ **`25844530`**.

---

## 98. CHECKLIST ÚNICO — **21/10c** · ✅ **Live v27.26.20**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **NF-AJUSTE-CUSTO-MANUAL-HOTFIX** | ✅ **Live** | **NÃO** | rateio · Qtd est. |

**Loja git:** `producao` @ **`25844530`**. **Shell:** `post_deploy_checklist_2110c_nf_ajuste_manual_hotfix.sh`.  
**Revert:** `rollback/pre-v272620-2110c-nf-ajuste-manual-hotfix` → **v27.26.19** @ **`3c2b5117`**.

---

## 97. CHECKLIST ÚNICO — **21/10b** · ✅ **Live v27.26.19**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **NF-FORN-UNIF-ALIAS** | ✅ **Live** | **SIM** `0149` | alias + path |
| 2 | **NF-AJUSTE-CUSTO-MANUAL** | ✅ **Live** | **NÃO** | rateio path |

**Loja git:** `producao` @ **`3c2b5117`**. **Shell:** `post_deploy_checklist_2110b_nf_forn_unif_ajuste.sh` (**migrate 0149**).  
**Revert:** `rollback/pre-v272619-2110b-nf-forn-unif-ajuste` → **v27.26.18** @ **`f4808353`**.

---

## 96. CHECKLIST ÚNICO — **21/10** · ✅ **Live v27.26.18**

| # | Pacote | Status | Migrate |
| - | ------ | ------ | ------- |
| 1 | **REPASSE-CENTRO-VILA-PDV** | ✅ **Live** | **SIM** `0148` |

**Loja git:** `producao` @ **`f4808353`**. **Shell:** `post_deploy_checklist_2110_repasse_centro_vila_pdv.sh` (**migrate 0148**).  
**Revert:** `rollback/pre-v272618-2110-repasse-centro-vila-pdv` → **v27.26.17** @ **`bb7a01a3`**.

---

## 95. CHECKLIST ÚNICO — **20/10d** · ✅ **Live v27.26.17**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **COMPRAS-FOLHA-MULTI-FORN** | ✅ **Live** | **NÃO** | **VERIFY_OK 17** + unit **6** |

**Loja git:** `producao` @ **`bb7a01a3`**. **Revert:** `rollback/pre-v272617-2010d-compras-folha-multi-forn` → **v27.26.16** @ **`09c4d28f`**. **Shell:** `post_deploy_checklist_2010d_compras_folha_multi_forn.sh`.

---

## 94. CHECKLIST ÚNICO — **20/10c** · ✅ **Live v27.26.16**

| # | Pacote | Status | Migrate | Prova |
| - | ------ | ------ | ------- | ----- |
| 1 | **REL-GRUPO-COLUNAS** | ✅ **Live** | **NÃO** | **22+17+30** |

**Loja git:** `producao` @ **`09c4d28f`**. **Revert:** `rollback/pre-v272616-2010c-rel-grupo-colunas` → **v27.26.15** @ **`93912908`**. **Shell:** `post_deploy_checklist_2010c_rel_grupo_colunas.sh`.
