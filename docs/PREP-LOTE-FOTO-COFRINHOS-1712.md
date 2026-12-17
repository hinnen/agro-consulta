# Lote 17/12 — colar foto + cofrinhos no Repasse

**Ainda não enviado.** Loja hoje **v27.26.238** @ `6504e6d1`. Alvo **v27.26.243**.

| # | Palavras de loja | Migrate |
| - | ---------------- | ------- |
| 1 | Colar foto no cadastro (Ctrl+V) | **NÃO** |
| 2 | Cofrinhos só no botão **Atualizar cofrinhos** | **SIM `0170`** (7 campos no config do Repasse; **sem tabela nova**) |

Corte isolado, **não** merge da `teste`. `models.py`/`urls.py` só o pedaço deste lote.

```bash
bash scripts/prep_lote_foto_cofrinhos_1712.sh
```

Candidato gerado neste preparo: `ec7e237fcdae9106aa12b724dae0d9c1b112bad7` (refazer se a ponta da loja mudar).

Na senha (depois da pausa): `git push origin "$candidato:refs/heads/producao"` — **sem** force, **sem** merge `teste`.

Volta: repor `6504e6d1` em `producao`. Não desfazer 0170 por Git se o build já aplicou.

**Fora:** Zap, catálogo/frete, PDF fiscal em massa, resto da `teste`.
