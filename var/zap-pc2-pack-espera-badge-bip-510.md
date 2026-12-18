# Pacote Zap PC2 — PR #510 (badge Esperando + som + Loja)

**Tip:** `273b3b3e` · **VERSION 27.26.86**  
**Base:** `whatsapp` · **ff-only** · **sem migrate** · **sem Render/`producao`**  
**Tag:** `pronto-loja-zap-espera-badge-bip-v27.26.86`

## O que sobe no PC2

1. Badge PWA / pílula laranja = Esperando da **Loja** do PC (padrão **Centro**).
2. Clique direito → Marcar como não lida.
3. Card vermelho compacto: Loja + Silenciar/Ativar + Liberar + volume.
4. Som = `espera-lembrete.mp3` (Sans MyInstants ~11 s), volume baixo; mudo corta; sem sobrepor.
5. Intervalo loja = **5 min**. Ensaio 15 s **só** com `zap_ensaio_pc` / `AGRO_WA_TESTE`.
6. Celular: Loja efetiva = **Todas** (sem seletor; não herda Centro).

## Cutover (mínimo downtime)

```bash
# Conferir (sem senha)
./scripts/cutover_zap_pc2_espera_badge_bip.sh

# Subir só com frase explícita + senha 99738595 na mesma mensagem do Renan
# (o script --exec também exige isso)
```

No PC2 depois do merge em `whatsapp`:

1. `git pull --ff-only` na pasta do Zap (`whatsapp`).
2. Reiniciar Django Zap se o serviço não recarregar sozinho.
3. **Ctrl+F5** no Zap PC (e celular).
4. Conferir Loja=Centro, Liberar som, Silenciar corta, próximo toque ~5 min.

Rollback: tag `rollback/pre-zap-espera-badge-bip-v272686` = tip `whatsapp` **antes** do merge.

## Bugbot fechado neste pacote

- Título Atendimentos × período → empilhados.
- Celular herda Centro → `lerAreaPc()` no celular = `todas`.
- Mudo/overlap/unmute/volume/stale/rail → commits anteriores do PR.

## Fora / atenção

- 🟠 Som Sans = copyright Undertale (Renan aprovou no pacote; pode trocar depois).
- Não mexe ponte Evolution / `.env` PC2.
- Não sobe `producao`/Render.
