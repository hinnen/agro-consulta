# Rollback — checklist 02/12d (lote único)

## Pacote

- **Versão:** `27.26.134`
- **Base loja:** `e7aa4e5e` (`v27.26.127`)
- **Commit pronto:** ver `scripts/prep_ready_0212d_lote_sefaz_rh_delivery.sha`
- **Migrate:** `0161` (EntradaNfeConfigAgro) — tabela de config; volta do código deixa a tabela (inofensiva)

## O que sobe neste lote

1. **SEFAZ-SSL-ROOT-YR** — Ciência/XML Ambiente Nacional  
2. **RH-HOLERITE-UMA-FOLHA** — duas vias numa folha A4  
3. **DELIVERY-INATIVO** — cadastro inativo some da vitrine  
4. **NF-EAN-SEC-CFG** — F11 confiar EAN opcional/caixa (padrão Off)

## Voltar

```bash
git push origin e7aa4e5e2181f6873cb063f21a3ecabc0d40350a:producao
```

Volta a loja para `v27.26.127`. **Só** com frase + senha.
