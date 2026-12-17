"""Recupera os campos de contrato dos eventos do período afetado e separa o que precisa de revisão.

    python notebooks/recupera_historico.py --saida saida
"""
import csv
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession

from notebooks._params import parametros
from src.config import ESQUEMA_FINAL
from src.pipeline import recupera
from src.relatorio import resumo
from src.source import le_csv


def grava_csv(df, caminho: Path, colunas):
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with caminho.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(colunas)
        for r in df.orderBy("id_evento").select(*colunas).collect():
            w.writerow(["" if v is None else (list(v) if isinstance(v, (list, tuple)) else v) for v in r])


def main(spark, eventos, registrados, historico, saida, janela_max_dias=None):
    ev, reg, hist = le_csv(spark, eventos, "eventos"), le_csv(spark, registrados, "registrados"), le_csv(spark, historico, "historico")
    res = recupera(ev, reg, hist, janela_max_dias=janela_max_dias)
    saida = Path(saida)
    grava_csv(res.elegiveis, saida / "eventos_elegiveis.csv", ESQUEMA_FINAL)
    grava_csv(res.revisao, saida / "eventos_revisao.csv", ESQUEMA_FINAL + ["campos_ausentes"])
    relatorio = resumo(res.todos)
    (saida / "resumo.json").write_text(json.dumps(relatorio, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(relatorio, ensure_ascii=False, indent=2))
    return relatorio


if __name__ == "__main__":
    p = parametros(eventos="data/eventos.csv", registrados="data/disparos_registrados.csv",
                   historico="data/historico_disparos.csv", saida="saida")
    spark = SparkSession.builder.master("local[2]").appName("recuperacao").config("spark.ui.enabled", "false") \
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    main(spark, **p)
