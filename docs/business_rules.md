# Regras (valores fictícios)

1. **Nenhum evento se perde nem se duplica.** O resultado tem exatamente uma linha por evento de entrada.
2. **Associação direta primeiro.** Data do evento = data do registro, mesmo usuário, mesmo template. Só vale se a OS veio preenchida.
3. **Associação temporal só para o que sobrou.** Mesmo telefone normalizado e mesmo template, com `data_disparo <= data_evento`; vence o disparo mais recente.
4. **Nunca um disparo posterior ao evento.** Uma interação não pode ser explicada por uma notificação enviada depois dela.
5. **Empate de data:** desempate por `id_disparo`. Se os candidatos empatados diferem em contrato, OS, segmento, DBM ou provedor, o evento é marcado `ambiguo`.
6. **Sem correspondência:** o evento é mantido, com os campos nulos e `metodo_associacao = sem_correspondencia`.
7. **Telefone:** descartar tudo depois do `@`, manter dígitos e remover o prefixo `55` apenas se o número tiver 12 ou 13 dígitos.
8. **Validação condicional (regra ilustrativa):** se o status é `entregue` ou `lida` **e** o usuário respondeu, devem estar preenchidos `contrato`, `os`, `segmento` e `data_disparo`. Falha de entrega e ausência de resposta permitem nulos.
9. **Inconsistente** vai para revisão interna com a lista de campos ausentes e não segue para a entrega principal.
