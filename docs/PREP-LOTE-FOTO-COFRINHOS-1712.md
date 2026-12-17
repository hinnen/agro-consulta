# Lote 17/12b — colar foto + cofrinhos no Repasse

**Ainda não enviado.** Loja hoje **v27.26.238** @ `6504e6d1a77e872a53e64df75fbc701a9add12d1`. Alvo **v27.26.243**.

Ponta `origin/producao` conferida neste preparo: **igual** à base. Árvore do candidato = a do `ec7e237f` (só o SHA do commit mudou).

| # | Palavras de loja | Migrate |
| - | ---------------- | ------- |
| 1 | Colar foto no cadastro (Ctrl+V) | **NÃO** |
| 2 | Cofrinhos só no botão **Atualizar cofrinhos** | **SIM `0170`** (7 campos; **sem tabela nova**) |

Corte isolado, **não** merge da `teste`. `models.py` só +7 linhas; `urls.py` só 2 rotas (`cofrinhos/status` e `cofrinhos/atualizar`). Build da loja já roda `python manage.py migrate --noinput` (`render.yaml` / `entrypoint.sh`).

## Preparo (já feito; pode repetir)

```bash
git fetch origin producao teste
bash scripts/prep_lote_foto_cofrinhos_1712.sh
bash scripts/cutover_loja_checklist_1712b_foto_cofrinhos.sh
```

Candidato atual: **`fa034a2c8297efca06e7b1e234fce9e5b21953be`**. Se a ponta da loja mudar, o prep **para** — refazer.

Provas VM (não loja): foto 14/14 · job cofrinho OK · overlay 190/190 · vila 308/308.

## Na senha (próximo chat) — pausa curta Centro e Vila

1. Lojas pausam venda/repasse/fechamento.
2. Conferir de novo a ponta = `6504e6d1`.
3. `bash scripts/cutover_loja_checklist_1712b_foto_cofrinhos.sh --exec` **com a frase e a senha na mesma chamada**, ou:

```bash
git push origin fa034a2c8297efca06e7b1e234fce9e5b21953be:refs/heads/producao
```

Sem force. Sem merge `teste`. Sem outra branch remota.

4. Aguardar Render **Live** no SHA `fa034a2c`. 0170 entra no build.
5. Smoke **só leitura** (não abre Repasse, não calcula cofre):

```bash
bash scripts/smoke_loja_1712b_leitura.sh
```

Chrome: **Ctrl+F5** nos dois PDVs. Conferir badge **v27.26.243**. Cadastro: colar foto. Repasse: só depois, se o Renan pedir — abrir **não** calcula; cofre só no botão.

## Volta (só com senha de novo)

Se o build **ainda não** aplicou 0170:

```bash
git push origin 6504e6d1a77e872a53e64df75fbc701a9add12d1:refs/heads/producao
```

Se 0170 já rodou: **não** desfazer migrate por Git. Manter pausa e tratar no chat.

## Fora deste lote

Zap, catálogo/frete, PDF fiscal em massa, resto da `teste`.
