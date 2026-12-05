# Schemas NF-e — Pacotes PL 010

## Vigência

| Pacote | Uso |
| ------ | --- |
| **PL_010h** (preferido) | NT 2026.005 — `cAtivSN`, `gTribSN` (Simples Nacional / reforma) |
| **PL_010f** (fallback) | Layout anterior com IBS/CBS do regime regular |

O validador (`nfe_saida_xml_validate_util`) escolhe **010h** se existir; senão 010f.

## Sync

```bash
./scripts/sync_nfe_xsd_pl010h.sh   # preferido
./scripts/sync_nfe_xsd_pl010f.sh   # fallback
```

Espelho: `nfephp-org/sped-nfe` → `schemes/PL_010h` / `PL_010_V1.30`.

## Reforma Tributária

Ver `docs/NFE_SAIDA_REFORMA_TRIBUTARIA_2026.md`. Com `AGRO_RT_SN_MODO=off` (padrão) o XML **não** leva IBS/CBS SN.
