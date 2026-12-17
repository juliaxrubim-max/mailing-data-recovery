"""Gera data/eventos.csv, data/disparos_registrados.csv e data/historico_disparos.csv (sintéticos, semente fixa)."""
from __future__ import annotations

import csv
import random
import sys
from datetime import date, timedelta
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
TEMPLATES = ["cobranca", "lembrete", "oferta"]
SEGMENTOS = ["movel", "residencial"]
PROVEDORES = ["OP1", "OP2", "OP3"]


def gera(semente: int = 11, clientes: int = 70):
    rnd = random.Random(semente)
    inicio = date(2026, 6, 1)
    historico, registrados, eventos = [], [], []
    n_disp = 0
    for i in range(clientes):
        # parte dos clientes mora no DDD 55 (telefone começa com 55: não pode perder esse trecho)
        telefone = f"55{rnd.randint(900000000, 999999999)}" if i % 10 == 0 else f"{rnd.choice([11, 21, 43, 47])}9{rnd.randint(10000000, 99999999)}"
        contrato, dbm, seg, op = f"C{i:04d}", f"DBM{i:04d}", rnd.choice(SEGMENTOS), rnd.choice(PROVEDORES)
        disparos = []
        for _ in range(rnd.randint(1, 3)):
            n_disp += 1
            d = inicio + timedelta(days=rnd.randint(0, 7))
            t = rnd.choice(TEMPLATES)
            venc = d + timedelta(days=rnd.randint(5, 15))
            disp = dict(id_disparo=f"D{n_disp:05d}", telefone=telefone, contrato=contrato, cod_provedor=op, dbm=dbm,
                        segmento=seg, os=f"OS{rnd.randint(1, 9)}", template=t, data_disparo=d,
                        data_vencimento=venc, aging=(venc - d).days)
            disparos.append(disp)
            historico.append(disp)
        for _ in range(rnd.randint(2, 6)):
            data_ev = inicio + timedelta(days=rnd.randint(1, 9))
            base = rnd.choice(disparos)
            template = base["template"] if rnd.random() < 0.85 else rnd.choice(TEMPLATES)
            prefixo = "55" if rnd.random() < 0.7 else ""   # parte dos ids traz o prefixo internacional, parte não
            usuario = f"{prefixo}{telefone}@canal.demo"
            status = rnd.choices(["entregue", "lida", "falhou"], [0.55, 0.2, 0.25])[0]
            respondeu = status != "falhou" and rnd.random() < 0.45
            motivo = rnd.choice(["numero_invalido", "sem_conta", "bloqueado"]) if status == "falhou" else ""
            eventos.append(dict(data_evento=data_ev, id_usuario=usuario, template=template, status=status,
                                motivo_falha=motivo, respondeu=str(respondeu).lower()))
            # parte dos eventos tem registro no mesmo dia (associação direta)
            if rnd.random() < 0.40:
                reg = dict(data_disparo=data_ev, id_usuario=usuario, template=template, id_disparo=base["id_disparo"],
                           telefone=telefone, contrato=contrato, cod_provedor=op, dbm=dbm, segmento=seg,
                           os=base["os"], data_vencimento=base["data_vencimento"], aging=base["aging"])
                sorteio = rnd.random()
                if sorteio < 0.10:
                    reg["os"] = ""                                   # registro parcial: não conta como correspondência
                registrados.append(reg)
                if 0.10 <= sorteio < 0.16:
                    registrados.append(dict(reg))                    # duplicata idêntica (multiplica o join)
                elif 0.16 <= sorteio < 0.19:
                    registrados.append(dict(reg, id_disparo=f"X{len(registrados):05d}", os="OS9"))  # conflito real
    return eventos, registrados, historico


def grava(caminho: Path, linhas: list[dict], colunas: list[str]):
    with caminho.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=colunas, lineterminator="\n")
        w.writeheader()
        for l in sorted(linhas, key=lambda r: tuple(str(r[c]) for c in colunas)):
            w.writerow(l)


def main(saida: Path = RAIZ / "data"):
    saida.mkdir(exist_ok=True)
    ev, reg, hist = gera()
    grava(saida / "eventos.csv", ev, ["data_evento", "id_usuario", "template", "status", "motivo_falha", "respondeu"])
    grava(saida / "disparos_registrados.csv", reg, ["data_disparo", "id_usuario", "template", "id_disparo", "telefone", "contrato",
                                                    "cod_provedor", "dbm", "segmento", "os", "data_vencimento", "aging"])
    grava(saida / "historico_disparos.csv", hist, ["id_disparo", "telefone", "contrato", "cod_provedor", "dbm", "segmento", "os",
                                                    "template", "data_disparo", "data_vencimento", "aging"])
    print(f"eventos={len(ev)} registrados={len(reg)} historico={len(hist)}")


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else RAIZ / "data")
