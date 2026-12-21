# Volta — clique das Prontas do dispenser + botão nas etiquetas (21/12)

Loja antes deste envio: **v27.26.296** @ `ec2ad155`.

Os dois entram no mesmo corte. A volta tira os dois juntos.

Só com frase explícita e senha na mesma mensagem:

```bash
git push origin ec2ad155:producao
```

Não criar branch `rollback/…`. Sem migrate neste pacote.

Isso só vale se a loja ainda estiver neste pacote em cima de `ec2ad155`. Se outro pacote tiver subido depois, não use este comando.
