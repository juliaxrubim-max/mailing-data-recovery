import importlib
import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src.config import ESQUEMA_FINAL
from src.pipeline import recupera
from src.relatorio import resumo
from src.source import le_csv
from tests.conftest import linhas

RAIZ = Path(__file__).resolve().parents[1]
U = lambda n: f"55119900000{n:02d}@canal.demo"
T = lambda n: f"119900000{n:02d}"


def ev(dia, n, status="entregue", resp=True, template="cobranca"):
    return (dia, U(n), template, status, None if status != "falhou" else "numero_invalido", resp)


def hist(idd, n, data, os="OS1", template="cobranca"):
    return (idd, T(n), f"C{n}", "OP1", "DBM1", "movel", os, template, data, "2026-06-20", 9)


def reg(n, data, idd, os="OS1", template="cobranca"):
    return (data, U(n), template, idd, T(n), f"C{n}", "OP1", "DBM1", "movel", os, "2026-06-20", 9)


@pytest.fixture
def cenario(eventos, registrados, historico):
    evs = [
        ev("2026-06-05", 1),                           # a: direta
        ev("2026-06-05", 2),                           # b: só temporal
        ev("2026-06-05", 3),                           # c: entregue+resposta sem nenhum disparo -> revisão
        ev("2026-06-05", 4, "falhou", False),          # d: falha sem disparo -> nulos legítimos
        ev("2026-06-05", 5),                           # e: registro parcial (sem OS) + histórico
        ev("2026-06-05", 6),                           # f: tem direta e histórico mais recente/antigo: direta vence
    ]
    regs = [reg(1, "2026-06-05", "D1"), reg(5, "2026-06-05", "D5", os=None), reg(6, "2026-06-05", "D6", os="OS6")]
    hists = [hist("D1", 1, "2026-06-03"), hist("D2", 2, "2026-06-03", os="OS2"), hist("D2b", 2, "2026-06-01", os="OS0"),
             hist("D5", 5, "2026-06-04", os="OS5"), hist("D6x", 6, "2026-06-04", os="OS-OUTRO")]
    return eventos(evs), registrados(regs), historico(hists)


def por_usuario(df):
    return {int(r.id_usuario.split("@")[0][-2:]): r for r in df.collect()}


def test_cenario_completo(cenario):
    r = recupera(*cenario)
    m = por_usuario(r.todos)
    assert {n: m[n].metodo_associacao for n in m} == {1: "direta", 2: "temporal", 3: "sem_correspondencia",
                                                       4: "sem_correspondencia", 5: "temporal", 6: "direta"}
    assert m[2].id_disparo == "D2" and m[5].os == "OS5"          # temporal pegou o mais recente
    assert m[6].os == "OS6"                                        # direta tem prioridade sobre a temporal
    assert {n: m[n].status_qualidade for n in m} == {1: "elegivel", 2: "elegivel", 3: "revisao", 4: "elegivel", 5: "elegivel", 6: "elegivel"}
    assert sorted(m[3].campos_ausentes) == ["contrato", "data_disparo", "os", "segmento"]


def test_nenhum_evento_e_perdido_ou_duplicado(cenario):
    r = recupera(*cenario)
    assert r.todos.count() == r.elegiveis.count() + r.revisao.count() == 6
    assert r.todos.select("id_evento").distinct().count() == 6
    assert r.todos.columns[:21] == ESQUEMA_FINAL


def test_associacao_nunca_aponta_para_disparo_futuro(cenario):
    r = recupera(*cenario)
    assert r.todos.filter(F.col("data_disparo") > F.col("data_evento")).count() == 0


def test_resultado_nao_depende_da_ordem_nem_do_particionamento(cenario):
    ev_, reg_, his_ = cenario
    a = recupera(ev_, reg_, his_).todos
    b = recupera(ev_.orderBy(F.desc("id_usuario")).repartition(3), reg_.repartition(2), his_.orderBy(F.desc("id_disparo")).repartition(4)).todos
    cols = [c for c in ESQUEMA_FINAL]
    assert linhas(a, *cols) == linhas(b, *cols)


def test_janela_maxima_manda_o_evento_para_sem_correspondencia(cenario):
    r = recupera(*cenario, janela_max_dias=0)
    assert por_usuario(r.todos)[2].metodo_associacao == "sem_correspondencia"


def test_resumo_conta_metodos_e_preenchimento(cenario):
    r = resumo(recupera(*cenario).todos)
    assert r["eventos"] == 6 and r["por_metodo"] == {"direta": 2, "sem_correspondencia": 2, "temporal": 2}
    assert r["com_contrato_antes"] == 0 and r["com_contrato_depois"] == 4 and r["por_qualidade"] == {"elegivel": 5, "revisao": 1}


# ------------------------------------------------------------------ dados sintéticos e notebook
def test_dados_sinteticos_sao_reproduziveis(tmp_path):
    gera = importlib.import_module("scripts.gera_dados_sinteticos")
    gera.main(tmp_path)
    for nome in ("eventos.csv", "disparos_registrados.csv", "historico_disparos.csv"):
        assert (tmp_path / nome).read_text() == (RAIZ / "data" / nome).read_text()


def test_fluxo_nos_dados_sinteticos(spark, tmp_path):
    nb = importlib.import_module("notebooks.recupera_historico")
    rel = nb.main(spark, str(RAIZ / "data/eventos.csv"), str(RAIZ / "data/disparos_registrados.csv"),
                  str(RAIZ / "data/historico_disparos.csv"), str(tmp_path))
    assert sum(rel["por_metodo"].values()) == sum(rel["por_qualidade"].values()) == rel["eventos"]
    assert {"direta", "temporal", "sem_correspondencia"} == set(rel["por_metodo"])
    assert rel["por_qualidade"].get("revisao", 0) > 0 and rel["ambiguos"] > 0
    assert json.loads((tmp_path / "resumo.json").read_text()) == rel
    revisao = (tmp_path / "eventos_revisao.csv").read_text().splitlines()
    assert revisao[0].endswith("campos_ausentes") and len(revisao) - 1 == rel["por_qualidade"]["revisao"]
