# Rollback — busca rápida em Fotos em lote (16/12)

**Pacote preparado:** v27.26.212 · corte isolado em cima da loja v27.26.208.

**Antes:** `origin/producao` @ `cc38a1c18bc226c097c2d40edf09adde2099d55b` · VERSION **27.26.208**.
**Corte preparado:** `7f7d52520f1b5da10a1229a77dc1845675afe7d9` · o pai é o SHA acima.

**Migrate:** nenhuma.
**O que volta:** a busca rápida de produto por nome, código GM e EAN em cada linha de Fotos em lote. O vínculo manual completo continua disponível.

**Reversão (somente com frase + senha na mesma autorização):**

```bash
git push origin cc38a1c18bc226c097c2d40edf09adde2099d55b:producao
```

Após qualquer corte, conferir `healthz`, Ctrl+F5 e Cadastro → Fotos em lote. A loja não foi alterada ao preparar este pacote.
