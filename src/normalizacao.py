"""Normalização do telefone e identificador auxiliar do evento."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.config import PREFIXO_PAIS, TAMANHOS_COM_PREFIXO


def telefone_do_usuario(coluna: str) -> Column:
    """Extrai o telefone nacional do identificador do usuário.

    1. descarta o componente da plataforma (tudo depois do ``@``);
    2. mantém só dígitos;
    3. remove o prefixo internacional **apenas** quando o tamanho confirma que ele existe.

    O terceiro passo importa: ``55`` também é um DDD válido. Remover ``^55`` sempre cortaria
    o início do telefone de quem mora nesse DDD.
    """
    base = F.split(F.col(coluna), "@").getItem(0)
    digitos = F.regexp_replace(base, r"\D", "")
    tem_prefixo = F.length(digitos).isin(*TAMANHOS_COM_PREFIXO) & digitos.startswith(PREFIXO_PAIS)
    return F.when(tem_prefixo, digitos.substr(len(PREFIXO_PAIS) + 1, 20)).otherwise(digitos)


def adiciona_id_evento(eventos: DataFrame) -> DataFrame:
    """Cria ``id_evento`` determinístico, para controlar a cardinalidade dos cruzamentos.

    Hash do conteúdo + número de sequência entre linhas idênticas. Duas execuções sobre os mesmos
    dados geram os mesmos ids, e eventos idênticos (duas interações iguais no mesmo dia) continuam
    distintos. Se a entrada já traz ``id_evento``, ele é mantido.
    """
    if "id_evento" in eventos.columns:
        return eventos
    chaves = eventos.columns
    seq = F.row_number().over(Window.partitionBy(*chaves).orderBy(F.lit(1)))
    hash_hex = F.lower(F.hex(F.xxhash64(*[F.col(c) for c in chaves])))
    return eventos.withColumn("id_evento", F.concat_ws("-", hash_hex, seq.cast("string"))).select("id_evento", *chaves)
