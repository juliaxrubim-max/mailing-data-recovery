# Recuperação de dados históricos de notificações

Pipeline em PySpark que reconstrói campos de contrato que deixaram de ser gravados em eventos de notificações ativas: associação direta, associação temporal em cascata, consolidação em um esquema único de 21 colunas e validação condicional que separa nulos legítimos de inconsistências. Reprodução técnica com dados sintéticos.

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-notebooks-FF3621)
![Testes](https://img.shields.io/badge/testes-49%20passando-2ea44f)
![Dados](https://img.shields.io/badge/dados-sint%C3%A9ticos-lightgrey)

## O problema

Os relatórios de notificações ativas passaram a sair com colunas de contrato em branco. O volume era alto e esses campos podem ser nulos de forma legítima (a notificação falhou, o usuário não respondeu), então não bastava procurar nulos. A investigação mostrou que o tracking global do chatbot, que registrava as informações contratuais, deixou de gravá-las. O cliente precisava dos dados históricos, então corrigir a origem não era suficiente: era preciso **reconstruir** o que faltava.

Uma fonte alternativa tinha o que faltava: o histórico dos arquivos de disparo (telefone, contrato, OS, segmento, vencimento, aging). O pipeline cruza os eventos com ela.

![Cascata de associação](docs/imagens/cascata-associacao.png)

## Como funciona

1. **Associação direta.** `LEFT JOIN` por data, usuário e template, preservando todos os eventos. Um identificador auxiliar controla a cardinalidade, e o evento só conta como resolvido se a OS veio preenchida.
2. **Associação temporal em cascata**, só para o que a direta não resolveu. Normaliza o telefone do identificador do usuário, cruza por telefone e template com `data_disparo <= data_evento` e escolhe, com `ROW_NUMBER`, o disparo anterior mais próximo.
3. **Consolidação.** Padroniza as duas saídas no esquema de 21 colunas, trata ambiguidade de nomes, inclui colunas ausentes, une com `unionByName` e verifica duplicidades.
4. **Validação condicional.** Regras que dependem do status da notificação e da resposta do usuário. Quem falha vai para revisão interna e não segue para a entrega.

A associação temporal é uma **hipótese baseada na melhor correspondência disponível**, não uma garantia de identificação do disparo original.

![Antes e depois do relatório](docs/imagens/antes-depois-relatorio.png)

## O que foi do trabalho real e o que é evolução desta demonstração

Este repositório **não é o código de produção**. Os dados são fictícios e a organização do código é uma reconstrução.

| Tema | Trabalho real | Evolução técnica da demonstração |
|---|---|---|
| Associação direta | `LEFT JOIN` por data, usuário e template; identificador auxiliar de cardinalidade | `id_evento` determinístico (hash + sequência); contagem de candidatos; marca de ambiguidade |
| Separação | Eventos com e sem OS identificada | Mantida; registro parcial (OS nula) não conta como correspondência |
| Associação temporal | Telefone normalizado, template, disparo anterior ou igual, `ROW_NUMBER` | Desempate determinístico por `id_disparo`; janela máxima opcional; marca de ambiguidade |
| Telefone | Remoção de componentes da plataforma e do prefixo internacional | Prefixo removido **só pelo tamanho**, para não cortar telefones do DDD 55; testado |
| Consolidação | 21 colunas, padronização, `UNION BY NAME`, tratamento de duplicidades | Mesmo esquema, com tipos explícitos e guarda contra evento duplicado |
| Qualidade | Regras condicionais, registros inconsistentes separados da entrega | Regras parametrizadas e lista de campos ausentes por evento |
| Correção definitiva | Feita depois, usando os extras de contato da plataforma | **Não implementada** aqui |
| Reenvio | Dados corrigidos encaminhados ao cliente | **Não implementado** aqui |
| Testes | Validação manual | 49 testes automatizados em Spark local, com mutações deliberadas para checar os testes |

Detalhes em [`docs/original-vs-demonstrativo.md`](docs/original-vs-demonstrativo.md).

## Estrutura

```
src/         config, normalizacao, associacao, consolidacao, qualidade, relatorio, pipeline, source
notebooks/   recupera_historico.py
data/        eventos.csv, disparos_registrados.csv, historico_disparos.csv (sintéticos)
scripts/     gera_dados_sinteticos.py
tests/       normalização, associação, consolidação e qualidade, pipeline
docs/        architecture.md, business_rules.md, data_dictionary.md, original-vs-demonstrativo.md
```

## Como rodar

```bash
pip install -r requirements.txt            # PySpark 3.5 e pytest; requer Java 17 ou superior
python scripts/gera_dados_sinteticos.py    # opcional: regenera data/*.csv
python notebooks/recupera_historico.py --saida saida
pytest -q                                  # 49 testes, cerca de 1 minuto
```

Saída em `saida/`: `eventos_elegiveis.csv`, `eventos_revisao.csv` (com `campos_ausentes`) e `resumo.json`.

Resultado da execução sintética (277 eventos): 100 pela associação direta, 118 pela temporal, 59 sem correspondência; 259 elegíveis e 18 para revisão. São números do exemplo, não de produção.

## Decisões técnicas

- **`LEFT JOIN` e não `INNER`.** Um evento sem correspondência continua existindo no relatório, com os campos nulos, e a validação decide se isso é legítimo.
- **Identificador determinístico.** Sem um id estável, não dá para contar candidatos por evento nem detectar multiplicação do join. O id é um hash do conteúdo mais um número de sequência entre linhas idênticas, então duas interações iguais no mesmo dia continuam distintas.
- **Ambiguidade explícita.** Se há candidatos empatados na melhor data com atributos diferentes, o evento recebe `ambiguo = true`. O desempate por `id_disparo` é só determinístico, não prova nada.
- **Prefixo `55` pelo tamanho.** `55` é o prefixo do país e também um DDD. Um `regexp_replace('^55', '')` ingênuo cortaria o início do telefone de quem mora nesse DDD. Há um teste que fixa isso.
- **Nulo legítimo x inconsistente.** A regra só se aplica quando o status e a resposta a exigem. Notificação que falhou, ou sem resposta, pode ter campo vazio.

## Limitações

- **Execução em Spark local.** Não foi executado no Databricks nem com dados reais.
- **Regra de qualidade ilustrativa.** Os campos obrigatórios reais não foram especificados; os usados são uma decisão fictícia.
- **Sem janela confirmada.** Não há limite de dias confirmado para a associação temporal. O parâmetro existe, mas o padrão é sem limite.
- **Empates de data continuam ambíguos**, e são apenas sinalizados.
- **Aging** vem como campo da fonte; a convenção de cálculo original não foi confirmada.
- **Fora do escopo:** correção definitiva pela fonte original, envio e reenvio dos relatórios, reconciliação de entregas pendentes.
- **Resultados.** Não há volumetria real dos registros recuperados nem medição formal de redução de custo computacional. O que o caso sustenta é o prazo de recuperação (cerca de dois dias) e o restabelecimento da entrega ao cliente.

## Uso de IA

O código original foi desenvolvido com apoio de IA. As regras de negócio, a estratégia de recuperação, a revisão e a validação foram conduzidas por mim. Esta reprodução também foi construída com apoio de IA, e o que ela afirma é verificado pelos testes e pelas execuções descritas acima.
