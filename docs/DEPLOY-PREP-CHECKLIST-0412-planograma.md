# Deploy PREP — 04/12 PLANOGRAMA-LEITURA

## Pacote

| Item | Valor |
|------|--------|
| Versão loja | `27.26.143` @ `fbbaa4ee` |
| Base loja | `6c447d71` (`v27.26.142`) |
| Estado | **no ar** · `/planograma/` responde 302 (pede login) |
| Patch | `scripts/prep_patch_checklist_0412_planograma.patch` |
| Corte | `scripts/cutover_loja_checklist_0412_planograma.sh` |
| Migrate | **NÃO** |

Não é a branch `teste` inteira. O horário do Zap fica de fora.

## Entra

Página `/planograma/` (busca nome, GM e código de barras; colunas produto, marca, GM e preço). Medidas na aba **8. Config** do cadastro.

## Não mexe

PDV · caixa · venda · nota · Zap · QR.

## Próximo chat (lojas pausadas)

Uma chamada, com a frase e a senha do Renan na mesma mensagem:

```bash
bash scripts/cutover_loja_checklist_0412_planograma.sh --exec "manda pra loja" SENHA
```

Sem essa chamada a loja não muda. Sem migrate. Smoke: abrir `/planograma/`, buscar um produto, ver a aba 8. Liberar as vendas.

## Volta

`git push origin 6c447d71:producao`
