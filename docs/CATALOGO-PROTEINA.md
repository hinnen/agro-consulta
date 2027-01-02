# Catálogo GM • anel de proteína • 02/01/2027

Só no teste. Base anterior 647319bc. Primeira implementação 3b7b49d2. Este complemento substitui alert por nota expansível e prioriza classificação/título para evitar confundir marca com espécie. Revisar o conjunto dos dois commits. Não promover toda a branch.

## Fluxo
- produtos/catalogo_delivery_util.py monta categoria_nome e subcategoria_nome até subcategoria4_nome. produtos/delivery_ficha.py (aplicar) monta ficha e reconstrói nome. O salvamento atual aceita proteína inteira de 1 a 100 ou vazia. Não arredondar silenciosamente rótulos com decimais. Nenhuma mudança de cadastro, banco ou migração.
- produtos/static/produtos/js/catalogo_delivery.js chama GMV.card e GMV.detail. produtos/static/produtos/gm/ficha.js contém faixasPB, perfilPB, seal e ligarFaixa. CSS original .seal, .note e cor do segmento. Cache do script no template produtos/templates/produtos/catalogo/catalogo_delivery.html atualizado. Conferir outros consumidores e cache antes do corte.
- Referências comerciais fixas, independentes de estoque, loja, filtros e preço. 100 × (PB − mínimo)/(máximo − mínimo), limitado a 0–100. Número central sempre é a PB declarada. Escala interna, não certificação, digestibilidade ou nota de qualidade. Sem PB, sem selo. Sem faixa ou classificação reconhecida, selo original. Toque na borda ou número alterna nota. 
- Ordem 1 Essencial (cadastro Standard), 2 Premium, 3 Premium Especial, 4 Super Premium. Fonte das faixas: proposta da conversa, arredondada e ampliada, sem validação estatística. Provisórias: Essencial gatos filhotes e castrados, cães pequenos filhotes e adultos, Premium cães filhotes pequenos. Sênior canino 1 e 2 sem escala. Tabela no JS, sem painel de edição.
- Perfil inferido por palavras, sem IDs fixos. Revisar grafias reais, categorias genéricas, títulos manuais, abreviações, raças específicas e dados conflitantes. Exclusões textuais de úmidos, light e dietas especiais não cobrem todos os nomes comerciais.

## Revisão antes de preparar corte
1. Seguir AGENTS.md, CARTAO.md, banana-roteiro.md, índice CHECKPOINT e docs/TESTE-LOCAL.md. Conferir git status e diferenças desde 647319bc. Não sobrescrever trabalho local.
2. Na raiz: node --check produtos/static/produtos/gm/ficha.js e node scripts/test_catalogo_proteina.cjs. DOM simulado, sem navegador ou banco. Verificar 36 combinações, 32 faixas e 4 sem faixa. Castrados: 32/Especial 29%, 30/Premium 40%, 35/Especial 71%.
3. Chrome local /catalogo/ em 320, 390 e 1366 px. Usar fixtures locais se faltarem fichas. Conferir lista, detalhe, prévia Gestão, cor, contraste e tamanho, sem corte ou deslocamento com nota fechada. Testar toque na nota sem abrir produto, teclado e leitor de tela (selo da lista fica dentro do botão de resumo), voltar, foto, Ver tamanhos, estoque, granel, saco, total e carrinho. Conferir ausência de erros no console e se o cache carregou a nova versão.
4. Não usar banco da loja. Se houver divergência corrigir só no teste e repetir. Reportar evidências e pendências. Produção exige autorização separada conforme AGENTS.md. Para reversão isolada restaurar só os trechos funcionais dos dois commits preservando mudanças posteriores.
