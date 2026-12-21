# Volta — fidelidade sem QR + dispenser (corte único 21/12)

Loja antes deste envio: **v27.26.282** @ `4c7cd32d`.

Os dois entram no mesmo corte. A volta tira os dois juntos.

Só com frase explícita e senha na mesma mensagem:

```bash
git push origin 4c7cd32d:producao
```

Não criar branch `rollback/…`. Sem migrate neste pacote.

O QR já impresso em `/cartao/<token>/` continua. A volta só tira a entrada `/fidelidade/` e as marcas da folha do dispenser.

Isso só vale se a loja ainda estiver neste pacote em cima de `4c7cd32d`. Se outro pacote tiver subido depois, não use este comando.
