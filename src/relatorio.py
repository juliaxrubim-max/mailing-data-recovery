"""Métricas de recuperação, para o relatório e para a auditoria."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def resumo(todos: DataFrame) -> dict:
    total = todos.count()
    por_metodo = {r["metodo_associacao"]: r["n"] for r in todos.groupBy("metodo_associacao").agg(F.count("*").alias("n")).collect()}
    por_qualidade = {r["status_qualidade"]: r["n"] for r in todos.groupBy("status_qualidade").agg(F.count("*").alias("n")).collect()}
    com_contrato = todos.filter(F.col("contrato").isNotNull()).count()
    return {
        "eventos": total,
        "por_metodo": dict(sorted(por_metodo.items())),
        "por_qualidade": dict(sorted(por_qualidade.items())),
        "ambiguos": todos.filter("ambiguo").count(),
        "com_contrato_antes": 0,   # o tracking não gravava o campo no período afetado
        "com_contrato_depois": com_contrato,
        "pct_com_contrato_depois": round(100 * com_contrato / total, 2) if total else 0.0,
    }
