# Rollback — pacote unificado 16/12 (Fotos lote + Entrega #39 + #44)

**Pacote:** v27.26.230 · corte isolado em cima da loja **v27.26.212**.

| | SHA / versão |
| --- | --- |
| **Antes (volta)** | `origin/producao` @ `fc2fcea9f32df30a1bc4fe58893e0a980922d2ce` · VERSION **27.26.212** |
| **Corte preparado** | `935de04c4a0115807f28da2972f809df4f298a0a` |

**Migrate:** nenhuma nova (0166+0167 de fotos já estão na loja desde o lote 15/12).

**O que volta:** busca avançada em Fotos em lote; pagamento de entrega antiga contando no caixa do dia escolhido (todas as formas pagas); rótulos **RECEBIDO HOJE/ONTEM** no PDV; aviso #44 na via do entregador.

**Fora deste pacote (continua só no teste):** catálogo/frete · Zap · FISCAL-PDF massa · resto do checklist só-teste.

**Reversão (somente frase + senha na mesma mensagem):**

```bash
git push origin fc2fcea9f32df30a1bc4fe58893e0a980922d2ce:producao
```

Depois: Ctrl+F5 nos PCs · `/healthz` · badge **v27.26.212**.