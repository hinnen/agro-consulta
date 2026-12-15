# Volta — lote 15/12 (NCM + fotos + PDV inativo)

A loja volta para o que está no ar agora: **v27.26.167** @ `f81e0328`.

**Migrate na volta:** não precisa reverter tabela manualmente se as migrações **0166** e **0167** (fotos em lote) ainda não rodaram no build anterior; se já rodaram, a volta de código **não** apaga tabelas (ficam órfãs — aceitável até novo deploy).

**Não mexe:** catálogo pedidos online, frete 0165, operação 0164.

Só com frase e senha na mesma mensagem:

```bash
git push origin f81e0328096d55683135ff68bf0833f2d29d2491:producao
```

Depois: Ctrl+F5 no PDV e no cadastro.