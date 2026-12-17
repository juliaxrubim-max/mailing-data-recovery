import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.source import ESQUEMAS


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("recuperacao-testes").config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.driver.host", "127.0.0.1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _df(spark, linhas, tabela):
    df = spark.createDataFrame(linhas, ESQUEMAS[tabela])
    for c in df.columns:
        if c.startswith("data_"):
            df = df.withColumn(c, F.to_date(c))
    return df


@pytest.fixture
def eventos(spark):
    """eventos([(data, usuario, template, status, motivo, respondeu), ...])"""
    return lambda linhas: _df(spark, linhas, "eventos")


@pytest.fixture
def registrados(spark):
    """registrados([(data, usuario, template, id_disparo, tel, contrato, op, dbm, seg, os, venc, aging), ...])"""
    return lambda linhas: _df(spark, linhas, "registrados")


@pytest.fixture
def historico(spark):
    """historico([(id_disparo, tel, contrato, op, dbm, seg, os, template, data_disparo, venc, aging), ...])"""
    return lambda linhas: _df(spark, linhas, "historico")


def linhas(df, *colunas):
    return sorted(tuple(r[c] for c in colunas) for r in df.select(*colunas).collect())
