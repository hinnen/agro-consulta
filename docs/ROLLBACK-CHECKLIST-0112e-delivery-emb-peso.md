# Rollback — checklist 01/12e (Delivery peso tamanhos)

## Pacote

- **Versão:** `27.26.127`
- **Base loja:** `c5939617` (`v27.26.126`)
- **Commit pronto:** ver `scripts/prep_ready_0112e_delivery_emb_peso.sha`
- **Sem migrate**

## O que sobe

- Cadastro Delivery → Outros tamanhos: rótulo/peso vêm do cadastro (etiqueta → GM → nome), não do `peso_texto` antigo do Delivery.

## Voltar

```bash
git push origin c5939617c304334636b95135c25e188db3a05caf:producao
```

Volta a loja para `v27.26.126`. Sem migrate para desfazer.
