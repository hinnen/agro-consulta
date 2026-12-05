# Reforma Tributária — IBS/CBS no Simples Nacional (GM Agro)

## Premissa da loja

- Centro e Vila: **Simples Nacional** (CRT **1**), **sem** regime regular do IBS/CBS.
- Cupom (NFC-e 65) e nota (NF-e 55) emitidos pelo Agro.

## Calendário (oficial)

| Marco | Data | Fonte |
| ----- | ---- | ----- |
| Tabelas DAS com parte IBS/CBS | **01/01/2027** | Resolução CGSN nº 196/2026 |
| Obrigatoriedade de informar IBS/CBS na NF-e/NFC-e do SN | **01/03/2027** | Ato Conjunto RFB/CGIBS nº 7/2026 |
| Schema `gTribSN` / `cAtivSN` em produção | desde **14/12/2026** | NT 2026.005 · PL **010h** |

> Janeiro/2027 = alíquotas no DAS. Março/2027 = obrigação no XML. Não misturar.

## O que o XML do SN (CRT 1, sem regular) deve ter

Por item:

1. `prod/cAtivSN` — atividade do Simples (`01` comércio/revenda, …).
2. `imposto/IBSCBS` com `CST` + `cClassTrib` + **`gTribSN`** (`gIBSSN` + `gCBSSN`).
3. **Não** informar `gIBSCBS` nem `tpRegimeIBSCBS`.

No total: `IBSCBSTot/vBCIBSCBS` + `gTribSN` (`vIBSSN`, `vCBSSN`).

Alíquotas = **efetivas do DAS** (RBT12 × repartição), **não** as 0,1%/0,9% do regime normal.

## Como o Agro liga isso (redundâncias)

Variável **`AGRO_RT_SN_MODO`**:

| Valor | Comportamento |
| ----- | ------------- |
| `off` (padrão) | Cupom/nota **iguais ao hoje** — zero risco na loja |
| `shadow` | Calcula e guarda trilha; **não** manda no XML |
| `force` | Manda no XML (prova no teste / homolog) |
| `auto` | Manda no XML só se `dhEmi` ≥ `AGRO_RT_SN_OBRIGATORIO_DESDE` (padrão `2027-03-01`) |

Alíquotas (obrigatórias para `force`/`auto`):

```
AGRO_RT_SN_P_IBS=0.0068
AGRO_RT_SN_P_CBS=0.6132
```

(Exemplo 1ª faixa Anexo I 2027/2028 — **o contador confirma** com a RBT12 real.)

Outras:

- `AGRO_RT_SN_OBRIGATORIO_DESDE=2027-03-01`
- `AGRO_RT_SN_BLOQUEAR_CST_GIBSCBS=1` — se ligado, bloqueia CST que no regime regular exigem `gIBSCBS` (risco rejeição **1022** na homolog SVRS).

Cadastro (overlay `cadastro_extras.fiscal`): `cst_ibs_cbs`, `c_class_trib`, `c_ativ_sn`.  
Vazio → padrão comércio interno `000` / `000001` / `01`.

**UI (05/12b · `RT-SN-CAD-FISCAL`):** aba **3. Fiscal** do cadastro ERP mostra os três campos com rótulos simples + «?». Produto novo / vazio → defaults; valor existente não apaga.

**Próximo:** carga em massa / Excel com as mesmas chaves (ainda não nesta fatia).

## Schemas

- Pacote ativo: **`produtos/schemas/nfe/PL_010h/`** (preferido pelo validador).
- Fallback: `PL_010f/`.
- Sync: `./scripts/sync_nfe_xsd_pl010h.sh`

## Arquivos

| Arquivo | Papel |
| ------- | ----- |
| `produtos/reforma_tributaria_sn_util.py` | Gate + cálculo + anexar XML |
| `produtos/nfce_sp_emissao_util.py` | Cupom |
| `produtos/nfe_saida_sp_emissao_util.py` | NF-e 55 |
| `produtos/tests_reforma_tributaria_sn.py` | Provas |

## Risco conhecido (SEFAZ)

Em homologação SVRS (nov/2026), CST `000` + só `gTribSN` (sem `gIBSCBS`) foi rejeitado **1022** em alguns testes de terceiros. A NT 2026.005 manda o SN sem regular **sem** `gIBSCBS`. Acompanhar NT/autorizador SP antes de ligar `force`/`auto` na loja.

## Checklist para o Renan

1. Contador confirma: lojas continuam no Simples; alíquotas efetivas do DAS.
2. No **teste**: `AGRO_RT_SN_MODO=force` + alíquotas → emitir cupom homolog e validar.
3. Só sobe na loja com frase + senha (passo 3). Até lá fica **só no teste**.
