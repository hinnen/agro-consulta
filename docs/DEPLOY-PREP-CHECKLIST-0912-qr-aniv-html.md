# Deploy PREP — 09/12 QR-ANIV-HTML

## Pacote

| Item | Valor |
|------|--------|
| Versão loja | `27.26.160` |
| Base loja | `4c081ae5` (`v27.26.159`) |
| Commit pronto | `29d7acb5` · tag `prep-0912-qr-aniv-html-v2726160` |
| Cutover | `scripts/cutover_loja_checklist_0912_qr_aniv_html.sh` |
| Migrate | **NÃO** |
| SHA HTML | `61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087` |

## Entra

`/qr/` = flyer HTML aniversário Agro Mais (Vila Elias): 12/12, sorteio 19/12, Zap e Como chegar.

## Não mexe

PDV · caixa · venda · `/centro` · `/vila` · Zap · merge `teste`.

## Na senha

```bash
bash scripts/cutover_loja_checklist_0912_qr_aniv_html.sh --exec "manda pra loja" 99738595
```

Smoke: Ctrl+F5 · `https://www.sistvale.com.br/qr/`

## Volta

`docs/ROLLBACK-CHECKLIST-0912-qr-aniv-html.md` → `4c081ae5`

**Nota:** se **PLANOGRAMA-EXPOSITOR** subir antes, a base muda — recalcular o corte.
