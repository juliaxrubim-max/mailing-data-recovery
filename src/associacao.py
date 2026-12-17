"""Associação direta e associação temporal em cascata."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.config import ATRIBUTOS_DISPARO, COLUNAS_DISPARO
from src.normalizacao import telefone_do_usuario


def _escolhe_melhor(candidatos: DataFrame, metodo: str) -> DataFrame:
    """Uma linha por evento, com a contagem de candidatos e a marca de ambiguidade.

    Ordem: disparo mais recente primeiro; empate de data resolvido por ``id_disparo`` (determinístico,
    mas apenas um desempate: não prova que aquele foi o disparo original).
    ``ambiguo`` = existem candidatos empatados na melhor data com atributos diferentes.
    """
    por_evento = Window.partitionBy("id_evento")
    ordem = por_evento.orderBy(F.col("data_disparo").desc_nulls_last(), F.col("id_disparo").asc_nulls_last())
    atributos = F.struct(*[F.col(c) for c in ATRIBUTOS_DISPARO])
    c = (candidatos
         .withColumn("qtd_candidatos", F.sum(F.col("id_disparo").isNotNull().cast("int")).over(por_evento).cast("int"))
         .withColumn("_melhor", F.max("data_disparo").over(por_evento))
         .withColumn("_empatados", F.collect_set(F.when(F.col("data_disparo") == F.col("_melhor"), atributos)).over(por_evento))
         .withColumn("ambiguo", F.size("_empatados") > 1)
         .withColumn("_pos", F.row_number().over(ordem)))
    return (c.filter(F.col("_pos") == 1).drop("_melhor", "_empatados", "_pos")
            .withColumn("metodo_associacao", F.when(F.col("os").isNotNull(), F.lit(metodo)).otherwise(F.lit("sem_correspondencia"))))


def associacao_direta(eventos: DataFrame, registrados: DataFrame) -> DataFrame:
    """LEFT JOIN por data, usuário e template. Preserva todos os eventos.

    Só registros com OS identificada contam como correspondência; um registro parcial (OS nula)
    não ajuda, e o evento segue para a associação temporal.
    """
    validos = registrados.filter(F.col("os").isNotNull())
    cond = ((F.col("e.data_evento") == F.col("m.data_disparo"))
            & (F.col("e.id_usuario") == F.col("m.id_usuario"))
            & (F.col("e.template") == F.col("m.template")))
    candidatos = (eventos.alias("e").join(validos.alias("m"), cond, "left")
                  .select(*[F.col(f"e.{c}") for c in eventos.columns], *[F.col(f"m.{c}") for c in COLUNAS_DISPARO]))
    return _escolhe_melhor(candidatos, "direta")


def associacao_temporal(eventos: DataFrame, historico: DataFrame, janela_max_dias: int | None = None) -> DataFrame:
    """Para o que a direta não resolveu: o disparo anterior ou igual mais próximo da interação.

    Cruza por telefone normalizado e template, com ``data_disparo <= data_evento``. ``janela_max_dias``
    limita a distância (None = sem limite; o limite real não foi confirmado).
    É uma hipótese de associação, não uma garantia de identificação do disparo original.
    """
    base = eventos.withColumn("_tel", telefone_do_usuario("id_usuario"))
    cond = ((F.col("e._tel") == F.col("h.telefone"))
            & (F.col("e.template") == F.col("h.template"))
            & (F.col("h.data_disparo") <= F.col("e.data_evento")))
    if janela_max_dias is not None:
        cond = cond & (F.datediff(F.col("e.data_evento"), F.col("h.data_disparo")) <= F.lit(janela_max_dias))
    candidatos = (base.alias("e").join(historico.alias("h"), cond, "left")
                  .select(*[F.col(f"e.{c}") for c in eventos.columns], *[F.col(f"h.{c}") for c in COLUNAS_DISPARO]))
    return _escolhe_melhor(candidatos, "temporal")
