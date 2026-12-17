"""Leitura dos CSVs sintéticos com esquema explícito."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ESQUEMAS = {
    "eventos": "data_evento string, id_usuario string, template string, status string, motivo_falha string, respondeu boolean",
    "registrados": ("data_disparo string, id_usuario string, template string, id_disparo string, telefone string, "
                    "contrato string, cod_provedor string, dbm string, segmento string, os string, "
                    "data_vencimento string, aging int"),
    "historico": ("id_disparo string, telefone string, contrato string, cod_provedor string, dbm string, "
                  "segmento string, os string, template string, data_disparo string, data_vencimento string, aging int"),
}


def le_csv(spark: SparkSession, caminho: str, tabela: str) -> DataFrame:
    df = spark.read.csv(str(caminho), header=True, schema=ESQUEMAS[tabela], nullValue="")
    for c in df.columns:
        if c.startswith("data_"):
            df = df.withColumn(c, F.to_date(c))
    return df
