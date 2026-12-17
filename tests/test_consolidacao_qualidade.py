import pytest
from pyspark.sql import functions as F

from src.config import ConfigError, ESQUEMA_FINAL, Regra, TIPOS
from src.consolidacao import ConsolidacaoInvalida, consolida, padroniza
from src.qualidade import separa, valida


def linha(**kw):
    base = dict(id_evento="E1", data_evento="2026-06-05", id_usuario="u", template="cobranca", status="entregue",
                motivo_falha=None, respondeu=True, id_disparo="D1", telefone="1", contrato="C1", cod_provedor="OP",
                dbm="DBM", segmento="movel", os="OS1", data_disparo="2026-06-03", data_vencimento="2026-06-10", aging=7,
                metodo_associacao="direta", qtd_candidatos=1, ambiguo=False)
    base.update(kw)
    return base


COLUNAS_LINHA = [c for c in ESQUEMA_FINAL if c != "status_qualidade"]


def df(spark, *linhas):
    ddl = ", ".join(f"{c} {'string' if TIPOS[c] == 'date' else TIPOS[c]}" for c in COLUNAS_LINHA)
    out = spark.createDataFrame([tuple(l[c] for c in COLUNAS_LINHA) for l in linhas], ddl)
    for c in COLUNAS_LINHA:
        if TIPOS[c] == "date":
            out = out.withColumn(c, F.to_date(c))
    return out


# ------------------------------------------------------------------ consolidação
def test_esquema_final_tem_21_colunas_na_ordem_e_tipos_certos(spark):
    p = padroniza(df(spark, linha()))
    assert len(ESQUEMA_FINAL) == 21 and p.columns == ESQUEMA_FINAL
    assert {f.name: f.dataType.simpleString() for f in p.schema.fields} == TIPOS


def test_colunas_ausentes_entram_nulas_e_colunas_extras_saem(spark):
    p = padroniza(spark.createDataFrame([("E1", "x")], "id_evento string, sobra string"))
    assert p.columns == ESQUEMA_FINAL and "sobra" not in p.columns
    assert p.first().contrato is None


def test_uniao_por_nome_ignora_a_ordem_das_colunas(spark):
    a = df(spark, linha(id_evento="E1"))
    b = df(spark, linha(id_evento="E2")).select(*reversed(a.columns))
    assert consolida(a, b).count() == 2


def test_consolidacao_recusa_evento_com_duas_linhas_diferentes(spark):
    a = df(spark, linha(os="OS1"))
    b = df(spark, linha(os="OS2"))
    with pytest.raises(ConsolidacaoInvalida):
        consolida(a, b)


def test_consolidacao_descarta_linha_totalmente_repetida(spark):
    a = df(spark, linha())
    assert consolida(a, a).count() == 1


# ------------------------------------------------------------------ qualidade
def valida_um(spark, **kw):
    return valida(padroniza(df(spark, linha(**kw)))).first()


def test_entregue_com_resposta_e_campo_obrigatorio_ausente_vai_para_revisao(spark):
    r = valida_um(spark, contrato=None, os=None)
    assert r.status_qualidade == "revisao" and sorted(r.campos_ausentes) == ["contrato", "os"]


def test_entregue_com_resposta_e_tudo_preenchido_e_elegivel(spark):
    assert valida_um(spark).status_qualidade == "elegivel"


def test_nulos_sao_legitimos_quando_a_notificacao_falhou(spark):
    assert valida_um(spark, status="falhou", respondeu=False, contrato=None, os=None).status_qualidade == "elegivel"


def test_nulos_sao_legitimos_quando_nao_houve_resposta(spark):
    assert valida_um(spark, respondeu=False, contrato=None).status_qualidade == "elegivel"


def test_texto_em_branco_conta_como_ausente(spark):
    assert valida_um(spark, contrato="   ").status_qualidade == "revisao"


def test_regra_so_olha_os_campos_que_ela_exige(spark):
    regras = (Regra("so_contrato", ("entregue",), True, ("contrato",)),)
    r = valida(padroniza(df(spark, linha(os=None))), regras).first()
    assert r.status_qualidade == "elegivel"


def test_varias_regras_somam_os_campos_ausentes_sem_repetir(spark):
    regras = (Regra("a", ("entregue",), True, ("contrato", "os")), Regra("b", ("entregue",), False, ("os", "dbm")))
    r = valida(padroniza(df(spark, linha(contrato=None, os=None, dbm=None))), regras).first()
    assert sorted(r.campos_ausentes) == ["contrato", "dbm", "os"]


def test_regra_com_campo_inexistente_e_erro(spark):
    with pytest.raises(ConfigError):
        valida(padroniza(df(spark, linha())), (Regra("x", ("entregue",), True, ("nao_existe",)),))


def test_separa_mantem_campos_ausentes_so_na_revisao(spark):
    v = valida(padroniza(df(spark, linha(id_evento="E1"), linha(id_evento="E2", contrato=None))))
    elegiveis, revisao = separa(v)
    assert elegiveis.count() == revisao.count() == 1
    assert "campos_ausentes" not in elegiveis.columns and "campos_ausentes" in revisao.columns
