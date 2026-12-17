"""Orquestra: direta -> temporal -> consolidação -> validação."""
from __future__ import annotations

from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.associacao import associacao_direta, associacao_temporal
from src.config import REGRAS_PADRAO
from src.consolidacao import consolida
from src.normalizacao import adiciona_id_evento
from src.qualidade import separa, valida


class Resultado(NamedTuple):
    todos: DataFrame
    elegiveis: DataFrame
    revisao: DataFrame


def recupera(eventos: DataFrame, registrados: DataFrame, historico: DataFrame,
             regras=REGRAS_PADRAO, janela_max_dias: int | None = None) -> Resultado:
    ev = adiciona_id_evento(eventos)
    direta = associacao_direta(ev, registrados)
    resolvidos = direta.filter(F.col("os").isNotNull())
    pendentes = direta.filter(F.col("os").isNull()).select(*ev.columns)
    temporal = associacao_temporal(pendentes, historico, janela_max_dias)
    todos = valida(consolida(resolvidos, temporal), regras)
    if todos.count() != ev.count():
        raise AssertionError("A recuperação alterou a quantidade de eventos")
    elegiveis, revisao = separa(todos)
    return Resultado(todos, elegiveis, revisao)
