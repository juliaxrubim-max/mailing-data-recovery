from src.associacao import associacao_direta, associacao_temporal
from src.normalizacao import adiciona_id_evento
from tests.conftest import linhas

EV = ("2026-06-05", "5511990000001@canal.demo", "cobranca", "entregue", None, True)


def reg(data="2026-06-05", usuario="5511990000001@canal.demo", template="cobranca", idd="D1", contrato="C1", os="OS1", seg="movel"):
    return (data, usuario, template, idd, "11990000001", contrato, "OP1", "DBM1", seg, os, "2026-06-12", 7)


def hist(idd, data, template="cobranca", contrato="C1", os="OS1", tel="11990000001"):
    return (idd, tel, contrato, "OP1", "DBM1", "movel", os, template, data, "2026-06-20", 9)


# ------------------------------------------------------------------ direta
def test_direta_casa_por_data_usuario_e_template(eventos, registrados):
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados([reg()])).first()
    assert (r.os, r.contrato, r.metodo_associacao, r.qtd_candidatos, r.ambiguo) == ("OS1", "C1", "direta", 1, False)


def test_direta_preserva_evento_sem_correspondencia(eventos, registrados):
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados([reg(data="2026-06-04")]))
    linha = r.first()
    assert r.count() == 1 and linha.os is None and linha.metodo_associacao == "sem_correspondencia" and linha.qtd_candidatos == 0


def test_direta_exige_template_igual(eventos, registrados):
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados([reg(template="oferta")]))
    assert r.first().metodo_associacao == "sem_correspondencia"


def test_direta_registro_parcial_sem_os_nao_conta(eventos, registrados):
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados([reg(os=None)]))
    assert r.first().metodo_associacao == "sem_correspondencia"


def test_direta_duplicata_identica_nao_multiplica_nem_e_ambigua(eventos, registrados):
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados([reg(), reg()]))
    linha = r.first()
    assert r.count() == 1 and linha.qtd_candidatos == 2 and linha.ambiguo is False


def test_direta_conflito_real_e_marcado_como_ambiguo_e_escolha_e_deterministica(eventos, registrados):
    regs = [reg(idd="D2", os="OS2"), reg(idd="D1", os="OS1")]
    a = associacao_direta(adiciona_id_evento(eventos([EV])), registrados(regs)).first()
    b = associacao_direta(adiciona_id_evento(eventos([EV])), registrados(list(reversed(regs))).repartition(2)).first()
    assert a.ambiguo is True and a.qtd_candidatos == 2
    assert (a.id_disparo, a.os) == (b.id_disparo, b.os) == ("D1", "OS1")


# ------------------------------------------------------------------ temporal
def test_temporal_escolhe_o_disparo_anterior_mais_proximo(eventos, historico):
    h = historico([hist("D1", "2026-06-01"), hist("D2", "2026-06-03", os="OS2"), hist("D3", "2026-06-04", os="OS3")])
    r = associacao_temporal(adiciona_id_evento(eventos([EV])), h).first()
    assert (r.id_disparo, r.os, r.metodo_associacao, r.qtd_candidatos) == ("D3", "OS3", "temporal", 3)


def test_temporal_ignora_disparo_posterior_ao_evento(eventos, historico):
    h = historico([hist("D1", "2026-06-03"), hist("D9", "2026-06-06", os="OS9")])
    assert associacao_temporal(adiciona_id_evento(eventos([EV])), h).first().id_disparo == "D1"


def test_temporal_aceita_disparo_no_mesmo_dia(eventos, historico):
    r = associacao_temporal(adiciona_id_evento(eventos([EV])), historico([hist("D1", "2026-06-05")])).first()
    assert r.id_disparo == "D1"


def test_temporal_so_futuro_nao_associa(eventos, historico):
    r = associacao_temporal(adiciona_id_evento(eventos([EV])), historico([hist("D9", "2026-06-06")])).first()
    assert r.metodo_associacao == "sem_correspondencia" and r.id_disparo is None


def test_temporal_exige_template_e_telefone(eventos, historico):
    h = historico([hist("D1", "2026-06-03", template="oferta"), hist("D2", "2026-06-03", tel="11990000002")])
    assert associacao_temporal(adiciona_id_evento(eventos([EV])), h).first().metodo_associacao == "sem_correspondencia"


def test_temporal_normaliza_telefone_do_ddd_55(eventos, historico):
    ev = ("2026-06-05", "5555999000001@canal.demo", "cobranca", "entregue", None, True)
    r = associacao_temporal(adiciona_id_evento(eventos([ev])), historico([hist("D1", "2026-06-03", tel="55999000001")])).first()
    assert r.id_disparo == "D1"


def test_temporal_empate_de_data_com_atributos_diferentes_e_ambiguo(eventos, historico):
    h = historico([hist("D2", "2026-06-03", os="OS2"), hist("D1", "2026-06-03", os="OS1")])
    r = associacao_temporal(adiciona_id_evento(eventos([EV])), h).first()
    assert r.ambiguo is True and r.id_disparo == "D1"


def test_temporal_empate_com_atributos_iguais_nao_e_ambiguo(eventos, historico):
    h = historico([hist("D1", "2026-06-03"), hist("D2", "2026-06-03")])
    assert associacao_temporal(adiciona_id_evento(eventos([EV])), h).first().ambiguo is False


def test_temporal_janela_maxima_opcional(eventos, historico):
    h = historico([hist("D1", "2026-06-01")])
    ev = adiciona_id_evento(eventos([EV]))
    assert associacao_temporal(ev, h).first().metodo_associacao == "temporal"
    assert associacao_temporal(ev, h, janela_max_dias=3).first().metodo_associacao == "sem_correspondencia"
    assert associacao_temporal(ev, h, janela_max_dias=4).first().metodo_associacao == "temporal"


def test_temporal_preserva_todos_os_eventos(eventos, historico):
    evs = [EV, ("2026-06-05", "5511990000009@canal.demo", "cobranca", "falhou", "x", False)]
    r = associacao_temporal(adiciona_id_evento(eventos(evs)), historico([hist("D1", "2026-06-03")]))
    assert r.count() == 2


def test_direta_registro_parcial_nao_ganha_do_completo_mesmo_com_id_menor(eventos, registrados):
    regs = [reg(idd="D0", os=None, contrato=None), reg(idd="D1")]
    r = associacao_direta(adiciona_id_evento(eventos([EV])), registrados(regs)).first()
    assert (r.metodo_associacao, r.id_disparo, r.qtd_candidatos) == ("direta", "D1", 1)
