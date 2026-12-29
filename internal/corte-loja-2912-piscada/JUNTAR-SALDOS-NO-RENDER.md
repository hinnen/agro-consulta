# Juntar os saldos dos 18 produtos (passo a passo do Renan)

**Quando:** depois que a versão **27.26.341** estiver no ar, com a loja fechada, sem venda acontecendo e sem contagem de estoque aberta.

Até lá as telas já mostram o saldo certo. Não precisa ter pressa.

## 1. Abrir

1. Entre no **Render** e abra o serviço da **loja**.
2. No menu do lado, clique em **Shell**.
3. Espere aparecer a linha para digitar.

## 2. Conferir (só mostra, não grava nada)

Cole e aperte Enter:

```
python manage.py juntar_saldo_duas_chaves conferir --arquivo /tmp/juncao.json
```

No fim tem de aparecer **Produtos: 18. Fora dos 18 esperados: nenhum**.

Copie tudo o que apareceu e mande no chat. **Espere a resposta antes de seguir.**

## 3. Aplicar (junta de verdade)

Na mesma janela, cole e aperte Enter:

```
python manage.py juntar_saldo_duas_chaves aplicar --arquivo /tmp/juncao.json
```

- Em **Frase**, digite: `pode juntar`
- Em **Senha**, digite a senha da loja. Ela não aparece enquanto você digita, é normal.

Tem de aparecer **Junção aplicada.**

Depois abra o GM6072 na Gestão e veja se o saldo é o mesmo da lista do passo 2, na coluna **depois**.

## 4. Desfazer (só se algo ficou errado)

```
python manage.py juntar_saldo_duas_chaves desfazer
```

- Em **Frase**, digite: `pode desfazer`
- Em **Senha**, digite a senha da loja.

As vendas feitas depois da junção continuam valendo.

## Se aparecer outra mensagem

- **O saldo mudou depois do conferir:** teve venda no meio. Nada foi gravado. Volte ao passo 2.
- **A junção já foi aplicada:** já está feito. Não soma de novo.
- **Senha ausente ou diferente** ou **Falta a frase:** nada foi gravado. Repita o passo.
- **Qualquer outra:** pare e mande no chat.

**Atenção:** se um dia for preciso voltar a versão da loja, faça o **desfazer** antes.
