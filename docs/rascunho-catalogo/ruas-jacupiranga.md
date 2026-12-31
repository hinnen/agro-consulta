# Ruas de Jacupiranga no catálogo

Lista local para sugerir rua no checkout. Funciona sem internet depois que a página abre. Sem consulta na hora.

## Fonte

- Principal: IBGE, Cadastro Nacional de Endereços para Fins Estatísticos, Censo 2022, arquivo municipal `3524600_JACUPIRANGA.zip`.
- Grafia com acento: OpenStreetMap, relação 298383, quando o nome bate.
- Extras: nomes do Centro que a loja já usava e não vieram nessas duas fontes (Rui Barbosa, Quatro de Junho, São Paulo, Nove de Julho, João Pessoa, Coronel José Gladiador, Prefeito Artur José).
- Gerado em 31/12/2026 por `scripts/gerar_ruas_jacupiranga.py`.
- Arquivo servido: `produtos/data/jacupiranga_ruas.json`.

ViaCEP e Correios não listam rua em Jacupiranga: a cidade tem CEP único 11940-000.

## O que entra

Só nome da via e bairro/localidade. Sem número de casa, coordenada, telefone ou nome de morador.

## Limitações

- CNEFE é de 2022. Rua nova depois disso pode faltar.
- OSM em Jacupiranga é incompleto. Nem toda rua ganha acento.
- Alguns bairros do CNEFE não batem com a lista do catálogo. A sugestão aparece mesmo assim; o bairro só é preenchido se existir no seletor.
- A lista não substitui o texto livre. Zona rural continua podendo digitar sítio, estrada ou porteira.
- IBGE e OSM podem divergir na grafia da mesma rua.

Para atualizar: `python scripts/gerar_ruas_jacupiranga.py` e conferir `node scripts/verify_catalogo_ruas.js`.
