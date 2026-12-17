"""Esquema, regras de qualidade e parâmetros. Todos os nomes e valores são fictícios."""
from __future__ import annotations

from dataclasses import dataclass


class ConfigError(ValueError):
    pass


COLUNAS_EVENTO = ["id_evento", "data_evento", "id_usuario", "template", "status", "motivo_falha", "respondeu"]
COLUNAS_DISPARO = ["id_disparo", "telefone", "contrato", "cod_provedor", "dbm", "segmento", "os",
                   "data_disparo", "data_vencimento", "aging"]
COLUNAS_META = ["metodo_associacao", "qtd_candidatos", "ambiguo", "status_qualidade"]
ESQUEMA_FINAL = COLUNAS_EVENTO + COLUNAS_DISPARO + COLUNAS_META   # 21 colunas

TIPOS = {
    "id_evento": "string", "data_evento": "date", "id_usuario": "string", "template": "string",
    "status": "string", "motivo_falha": "string", "respondeu": "boolean",
    "id_disparo": "string", "telefone": "string", "contrato": "string", "cod_provedor": "string",
    "dbm": "string", "segmento": "string", "os": "string", "data_disparo": "date",
    "data_vencimento": "date", "aging": "int",
    "metodo_associacao": "string", "qtd_candidatos": "int", "ambiguo": "boolean", "status_qualidade": "string",
}

# Atributos que, se diferirem entre candidatos empatados, tornam a associação ambígua.
ATRIBUTOS_DISPARO = ["contrato", "os", "segmento", "dbm", "cod_provedor"]

PREFIXO_PAIS = "55"
TAMANHOS_COM_PREFIXO = (12, 13)   # 55 + DDD(2) + 8 ou 9 dígitos


@dataclass(frozen=True)
class Regra:
    """Se o evento tem um destes status (e resposta, se exigida), os campos não podem ser nulos."""
    nome: str
    status: tuple[str, ...]
    exige_resposta: bool
    campos: tuple[str, ...]


# Regra ilustrativa: os campos obrigatórios reais não foram especificados.
REGRAS_PADRAO = (
    Regra("entregue_com_resposta", ("entregue", "lida"), True, ("contrato", "os", "segmento", "data_disparo")),
)


def valida_regras(regras) -> None:
    for r in regras:
        invalidos = [c for c in r.campos if c not in ESQUEMA_FINAL]
        if invalidos:
            raise ConfigError(f"Regra '{r.nome}' usa campos fora do esquema: {invalidos}")
