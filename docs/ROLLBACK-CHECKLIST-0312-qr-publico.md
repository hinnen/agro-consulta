# Rollback — checklist 03/12 QR-PUBLICO-BANNER

## Pacote

- **Versão:** `27.26.139`
- **Base loja:** `6fc403f5` (`v27.26.134`)
- **Migrate:** `0162` (tabela `QrPublicoConteudoAgro`; volta do código deixa a tabela — inofensiva)

## Voltar

```bash
git push origin 6fc403f508c99de353c5e49998e8507d18ae3912:producao
```

Volta a loja para `v27.26.134`. **Só** com frase + senha.
A URL `/qr/` some até subir de novo; o QR impresso do banner continua apontando para o mesmo endereço.
