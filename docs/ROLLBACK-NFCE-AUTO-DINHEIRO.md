# Volta — NFC-E-AUTO-DINHEIRO (v27.26.191)

Volta para a loja **antes** deste corte: **v27.26.184** @ `6c9bc7c3`.

Sem migrate. Só com frase e senha na mesma mensagem:

```bash
git push origin 6c9bc7c3a5ab78ca205dc36f0b7736c64652acf0:producao
```

**Ativar cupom automático em dinheiro depois:** no Render, `NFC_E_AUTO_DINHEIRO=true` e restart (sem novo deploy de código).