# Arquitetura

```mermaid
flowchart TD
    E[Eventos sem campos de contrato] --> ID[id_evento determinístico]
    R[Disparos registrados] --> D
    ID --> D[Associação direta<br/>LEFT JOIN data + usuário + template]
    D --> Q{OS identificada?}
    Q -->|Sim| P[Padronização 21 colunas]
    Q -->|Não| N[Normaliza telefone]
    H[Histórico de disparos] --> T
    N --> T[Associação temporal<br/>disparo anterior mais próximo]
    T --> P
    P --> U[unionByName + guarda de duplicidade]
    U --> V{Validação condicional}
    V -->|Elegível| OK[Entrega]
    V -->|Inconsistente| REV[Revisão interna]
```

## Linha do tempo do incidente

```mermaid
flowchart LR
    A[Tracking deixa de gravar<br/>campos de contrato] --> B[Relatório com colunas em branco]
    B --> C[Recuperação histórica<br/>este pipeline]
    C --> D[Dados históricos entregues]
    A --> E[Correção da origem<br/>extras de contato]
    E --> F[Validação preventiva no fim da rotina]
```

A recuperação histórica e a correção definitiva têm objetivos diferentes. A primeira recupera o que deixou de ser gravado. A segunda restabelece uma rotina recorrente mais eficiente, porque manter a recuperação para sempre acrescentaria complexidade e custo à rotina diária. Só a primeira, e a validação, estão reproduzidas aqui.

## Módulos

| Módulo | Responsabilidade |
|---|---|
| `config.py` | Esquema de 21 colunas, tipos, regras de qualidade |
| `normalizacao.py` | Telefone nacional a partir do id do usuário; `id_evento` |
| `associacao.py` | Associação direta e temporal; candidatos, ambiguidade, desempate |
| `consolidacao.py` | Padronização do esquema, união e guarda de duplicidade |
| `qualidade.py` | Regras condicionais, lista de campos ausentes, separação |
| `pipeline.py` | Orquestra as etapas e confere que nenhum evento se perde |
| `relatorio.py` | Resumo por método e por status de qualidade |
