# Deploy PREP — 07/12b LINK-CURTO-CENTRO-VILA

## Pacote

| Item | Valor |
|------|--------|
| Versão loja (alvo) | `27.26.159` |
| Base loja | `888b5318` (`v27.26.154` PLANOGRAMA-SAVE) |
| Commit pronto | `c6a161fd` (em cima da base; reutilizado pelo cutover) |
| Patch | `scripts/prep_patch_checklist_0712b_link_curto_centro_vila.patch` |
| Corte | `scripts/cutover_loja_checklist_0712b_link_curto_centro_vila.sh` |
| Commits origem (teste) | Centro `bf70770b` · Vila `7f60c3e6` |
| Migrate | **NÃO** |

Não é a branch `teste` inteira. **Fora deste corte:** RT-SN-CAD-FISCAL · RT-SN-IBSCBS · ZAP-HORARIO-LOJA · AGENTS-AT-CLOUD · merge completo de `teste`.

## Entra

Links curtos públicos:

- `https://sistvale.com.br/centro` (+ `/centro/`) → Maps GPS → unidade **Centro**
- `https://sistvale.com.br/vila` (+ `/vila/`) → Maps GPS → unidade **Vila Elias**

Página SSR **HTTP 200** com Open Graph + botão **Abrir rota**. Sem encurtador externo.

## Não mexe

PDV · caixa · venda · Zap · `/qr/` (flyer + Como chegar) · planograma · fiscal.

## Pausa mínima

Público só (`/centro` e `/vila`). **~1–2 min** de pausa nas vendas basta (build Render curto, sem migrate). Pode liberar assim que `/healthz` e as duas rotas responderem.

## Próximo chat (lojas pausadas)

Uma chamada, com a frase e a senha do Renan na mesma mensagem:

```bash
bash scripts/cutover_loja_checklist_0712b_link_curto_centro_vila.sh --exec "manda pra loja" SENHA
```

Sem essa chamada a loja **não** muda. Smoke: abrir `/centro` e `/vila` no celular → página + Maps; Ctrl+F5 se cache; liberar vendas.

## Volta

`docs/ROLLBACK-CHECKLIST-0712b-link-curto-centro-vila.md` → `888b5318`
