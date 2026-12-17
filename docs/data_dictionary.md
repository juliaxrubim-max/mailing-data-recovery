# Dicionário de dados (sintéticos)

## Entradas
**`data/eventos.csv`:** `data_evento`, `id_usuario` (telefone com ou sem prefixo, mais um componente da plataforma depois do `@`), `template`, `status` (`entregue`, `lida`, `falhou`), `motivo_falha`, `respondeu`.

**`data/disparos_registrados.csv`:** registros do mesmo dia do evento, usados na associação direta. `data_disparo`, `id_usuario`, `template` e os campos do disparo abaixo. Uma parte vem sem OS, uma parte duplicada de forma idêntica e uma parte em conflito.

**`data/historico_disparos.csv`:** histórico de arquivos de disparo, usado na associação temporal. Os campos do disparo mais `template`.

Campos do disparo: `id_disparo`, `telefone`, `contrato`, `cod_provedor`, `dbm`, `segmento`, `os`, `data_disparo`, `data_vencimento`, `aging`.

## Saída (21 colunas)
| Grupo | Colunas |
|---|---|
| Evento (7) | `id_evento`, `data_evento`, `id_usuario`, `template`, `status`, `motivo_falha`, `respondeu` |
| Disparo (10) | `id_disparo`, `telefone`, `contrato`, `cod_provedor`, `dbm`, `segmento`, `os`, `data_disparo`, `data_vencimento`, `aging` |
| Controle (4) | `metodo_associacao` (`direta`, `temporal`, `sem_correspondencia`), `qtd_candidatos`, `ambiguo`, `status_qualidade` (`elegivel`, `revisao`) |

`eventos_revisao.csv` inclui ainda `campos_ausentes`.
