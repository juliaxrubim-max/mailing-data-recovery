# Trabalho real × demonstração

| Item | Trabalho real | Esta demonstração |
|---|---|---|
| Ambiente | Python, PySpark e Databricks | PySpark local; `main(...)` em script |
| Dados | Reais, não reproduzidos aqui | 100% sintéticos |
| Identificação do problema | Sinalizada pelo cliente; investigada por mim até o tracking global | Não se aplica |
| Recuperação histórica | Em cerca de 2 dias | Reconstrução da lógica |
| Correção definitiva | Prazo de 1 semana acordado com o cliente; usa os extras de contato | Não implementada |
| Controles preventivos | Etapa de validação no fim da rotina | Reconstruída (`qualidade.py`) |
| Esquema | 21 colunas | 21 colunas, com tipos explícitos |
| Volumetria e custo | Não medidos formalmente | Não medidos |

## Acrescentado só na demonstração
- `id_evento` determinístico e contagem de candidatos por evento.
- Marca de ambiguidade e desempate determinístico na associação temporal.
- Janela máxima opcional (o limite real não foi confirmado).
- Remoção do prefixo `55` condicionada ao tamanho do número.
- Lista de campos ausentes por evento na revisão.
- Guardas: nenhum evento perdido, nenhum duplicado.
- 49 testes, com mutações deliberadas para verificar que os testes detectam defeitos reais.

Não afirmo que o código original não tinha algum destes cuidados; a lista descreve o que a reprodução faz e testa.

## O que a demonstração não prova
- Que o pipeline funciona no Databricks com dados reais.
- A taxa de acerto da associação temporal sobre dados reais.
- Qualquer economia de custo computacional.
