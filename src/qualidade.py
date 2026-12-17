"""Validação condicional: separa nulos legítimos de inconsistências."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.config import REGRAS_PADRAO, Regra, valida_regras


def _ausente(campo: str) -> Column:
    c = F.col(campo)
    return c.isNull() | (F.trim(c.cast("string")) == "")


def _campos_ausentes(regra: Regra) -> Column:
    """Lista dos campos faltantes, só se a regra se aplica ao evento (status e resposta)."""
    aplica = F.col("status").isin(*regra.status)
    if regra.exige_resposta:
        aplica = aplica & (F.col("respondeu") == F.lit(True))
    faltando = F.filter(F.array(*[F.when(_ausente(c), F.lit(c)) for c in regra.campos]), lambda x: x.isNotNull())
    return F.when(aplica, faltando).otherwise(F.array().cast("array<string>"))


def valida(df: DataFrame, regras=REGRAS_PADRAO) -> DataFrame:
    """Acrescenta ``status_qualidade`` (elegivel | revisao) e ``campos_ausentes``.

    Um evento com falha de entrega, ou sem resposta, pode ter campos nulos de forma legítima;
    só é inconsistente quando a regra aplicável exige o campo e ele não veio.
    """
    valida_regras(regras)
    ausentes = F.array_distinct(F.flatten(F.array(*[_campos_ausentes(r) for r in regras])))
    return (df.withColumn("campos_ausentes", ausentes)
            .withColumn("status_qualidade", F.when(F.size("campos_ausentes") > 0, "revisao").otherwise("elegivel")))


def separa(validado: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(elegíveis para a entrega, revisão interna). Os de revisão mantêm ``campos_ausentes``."""
    elegiveis = validado.filter(F.col("status_qualidade") == "elegivel").drop("campos_ausentes")
    revisao = validado.filter(F.col("status_qualidade") == "revisao")
    return elegiveis, revisao
