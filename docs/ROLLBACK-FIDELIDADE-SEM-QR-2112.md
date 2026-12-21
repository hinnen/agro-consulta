# Volta — fidelidade sem QR (21/12/2026)

Loja antes deste envio: **v27.26.282** @ `4c7cd32d`.

Volta, só com frase explícita e senha na mesma mensagem:

```bash
git push origin 4c7cd32d:producao
```

Não criar branch `rollback/…`. Sem migrate neste pacote.
O QR já impresso em `/cartao/<token>/` continua. A volta só tira a entrada `/fidelidade/`.
