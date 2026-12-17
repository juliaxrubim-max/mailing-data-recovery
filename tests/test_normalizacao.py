import pytest
from pyspark.sql import functions as F

from src.normalizacao import adiciona_id_evento, telefone_do_usuario
from tests.conftest import linhas


@pytest.mark.parametrize("usuario,esperado", [
    ("5511990000001@canal.demo", "11990000001"),        # prefixo + plataforma
    ("11990000001@canal.demo", "11990000001"),          # sem prefixo
    ("551133334444@canal.demo", "1133334444"),          # fixo com prefixo (12 dígitos)
    ("5555999000001@canal.demo", "55999000001"),        # DDD 55 com prefixo: tira só o primeiro 55
    ("55999000001@canal.demo", "55999000001"),          # DDD 55 sem prefixo: NÃO pode perder o 55
    ("+55 (11) 99000-0001@canal.demo", "11990000001"),  # pontuação
    ("5511990000001", "11990000001"),                   # sem componente de plataforma
])
def test_telefone_normalizado(spark, usuario, esperado):
    df = spark.createDataFrame([(usuario,)], "id_usuario string")
    assert df.select(telefone_do_usuario("id_usuario").alias("t")).first().t == esperado


def test_telefone_nulo_continua_nulo(spark):
    df = spark.createDataFrame([(None,)], "id_usuario string")
    assert df.select(telefone_do_usuario("id_usuario").alias("t")).first().t is None


def test_remocao_ingenua_de_55_erraria_o_ddd_55(spark):
    """Por que o tamanho importa: regexp ^55 sempre cortaria o telefone de quem mora no DDD 55."""
    df = spark.createDataFrame([("55999000001@canal.demo",)], "id_usuario string")
    ingenuo = df.select(F.regexp_replace(F.split("id_usuario", "@")[0], "^55", "").alias("t")).first().t
    assert ingenuo == "999000001"
    assert df.select(telefone_do_usuario("id_usuario").alias("t")).first().t == "55999000001"


def test_id_evento_e_deterministico_e_distingue_eventos_identicos(eventos):
    base = [("2026-06-05", "u1@x", "cobranca", "entregue", None, True)] * 2 + [("2026-06-05", "u2@x", "cobranca", "falhou", "x", False)]
    a = adiciona_id_evento(eventos(base))
    b = adiciona_id_evento(eventos(list(reversed(base))).repartition(3))
    ids_a = sorted(r.id_evento for r in a.collect())
    assert ids_a == sorted(r.id_evento for r in b.collect())
    assert len(set(ids_a)) == 3                      # os dois eventos idênticos seguem distintos
    assert adiciona_id_evento(a).columns == a.columns   # já tem id: não recria
