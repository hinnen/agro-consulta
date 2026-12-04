# Deploy PREP — 04/12b PLANOGRAMA-SAVE-CADASTRO

## Pacote

| Item | Valor |
|------|--------|
| Versão loja | `27.26.154` @ `888b5318` |
| Base loja | `fbbaa4ee` (`v27.26.143`) |
| Estado | **no ar** · `/healthz` 200 · `/planograma/` 302 |
| Patch | `scripts/prep_patch_checklist_0412b_planograma_save.patch` |
| Corte | `scripts/cutover_loja_checklist_0412b_planograma_save.sh` |
| Migrate | **NÃO** |

Não é a branch `teste` inteira. O horário do Zap fica de fora.

## Entra

Salvar no `/planograma/` grava no AgroConsulta (aba **8**), mesmo sem armazenamento local do Chrome. Buscar o produto traz as medidas já preenchidas. Alterar de um lado reflete no outro.

## Não mexe

PDV · caixa · venda · nota · Zap · QR.

## Próximo chat (lojas pausadas)

Uma chamada, com a frase e a senha do Renan na mesma mensagem:

```bash
bash scripts/cutover_loja_checklist_0412b_planograma_save.sh --exec "manda pra loja" SENHA
```

Sem essa chamada a loja não muda. Sem migrate. Smoke: Ctrl+F5 em `/planograma/`, buscar produto com medida, salvar, abrir aba 8. Liberar as vendas.

## Volta

`git push origin fbbaa4ee:producao`
