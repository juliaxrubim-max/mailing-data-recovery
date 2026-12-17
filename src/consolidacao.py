"""Padronização do esquema e união dos dois caminhos de associação."""
from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import ESQUEMA_FINAL, TIPOS


class ConsolidacaoInvalida(AssertionError):
    pass


def padroniza(df: DataFrame) -> DataFrame:
    """Leva o DataFrame ao esquema final de 21 colunas, na mesma ordem e com os mesmos tipos.

    Colunas ausentes entram como nulas; colunas fora do esquema são descartadas de propósito
    (evita ambiguidade de nomes herdada dos joins).
    """
    return df.select(*[(F.col(c).cast(TIPOS[c]) if c in df.columns else F.lit(None).cast(TIPOS[c])).alias(c)
                       for c in ESQUEMA_FINAL])


def consolida(*partes: DataFrame) -> DataFrame:
    """``unionByName`` das partes padronizadas, com guarda contra multiplicação de registros."""
    uniao = reduce(lambda a, b: a.unionByName(b), [padroniza(p) for p in partes]).dropDuplicates()
    total = uniao.count()
    unicos = uniao.select("id_evento").distinct().count()
    if total != unicos:
        raise ConsolidacaoInvalida(f"{total - unicos} evento(s) com mais de uma linha após a consolidação")
    return uniao
