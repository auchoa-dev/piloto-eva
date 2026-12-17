"""Simulador dos sistemas de origem da fábrica de notebooks EVA.

ERP (CSV ';', decimal com vírgula): fornecedores (snapshot) e recebimentos de lotes de placas.
MES (JSON Lines): producao por linha e turno, com o lote de placa usado.

Gera o lote D-1 e envia ao Volume eva.landing.raw pela Files API do Databricks,
com host e token da Connection AIRFLOW_CONN_DATABRICKS_DEFAULT do .env.

    python simulator/simulator.py                    # ontem (D-1)
    python simulator/simulator.py --date 2026-12-10  # um dia específico (backfill)
    python simulator/simulator.py --local saida/     # grava local, sem Databricks
"""
import argparse
import csv
import io
import json
import random
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

VOLUME = "/Volumes/eva/landing/raw"
FUSO = timezone(timedelta(hours=-4))  # Manaus

# id, nome, país, lead time (dias), taxa de defeito da placa: diferença que a gold vai mostrar
FORNECEDORES = [
    ("F01", "Placatec Ltda", "BR", 7, 0.010),
    ("F02", "Shenzhen BoardWorks", "CN", 30, 0.030),
    ("F03", "Taipei Circuits", "TW", 21, 0.015),
    ("F04", "Manaus Eletronica", "BR", 5, 0.020),
    ("F05", "Penang PCB", "MY", 25, 0.050),
]
TAXA_DEFEITO = {f[0]: f[4] for f in FORNECEDORES}
LINHAS = ["L1", "L2", "L3"]
TURNOS = {"A": 6, "B": 14, "C": 22}  # hora de início
MODELOS = ["EVA Air 13", "EVA Pro 14", "EVA Max 16"]
DEFEITOS = ["SOLDA_FRIA", "CURTO", "COMPONENTE_AUSENTE", "TELA_MORTA"]


# ---------- dados limpos (funções puras: mesma data + seed = mesmo resultado) ----------

def fornecedores(d, seed):
    return [{"fornecedor_id": i, "nome": n, "pais": p, "lead_time_dias": lt, "ativo": True}
            for i, n, p, lt, _ in FORNECEDORES]


def recebimentos(d, seed):
    rng = random.Random(f"{seed}-rec-{d}")
    return [{"recebimento_id": f"RC-{d:%Y%m%d}-{fid}",
             "data_recebimento": d.isoformat(),
             "fornecedor_id": fid,
             "lote_placa": f"LT-{d:%Y%m%d}-{fid}",
             "quantidade": rng.randrange(200, 1500, 50),
             "custo_unitario": round(rng.uniform(180, 420), 2)}
            for fid, *_ in FORNECEDORES if rng.random() < 0.6]


def producao(d, seed):
    rng = random.Random(f"{seed}-prod-{d}")
    # usa lotes recebidos nos 5 dias anteriores
    lotes = [r for k in range(1, 6) for r in recebimentos(d - timedelta(k), seed)]
    rows = []
    for linha in LINHAS:
        for turno, hora in TURNOS.items():
            lote = rng.choice(lotes)
            planejada = rng.randrange(80, 160, 10)
            produzida = int(planejada * rng.uniform(0.80, 1.02))
            reprovada = sum(rng.random() < TAXA_DEFEITO[lote["fornecedor_id"]] for _ in range(produzida))
            inicio = datetime(d.year, d.month, d.day, hora, tzinfo=FUSO)
            rows.append({"evento_id": f"PR-{d:%Y%m%d}-{linha}-{turno}",
                         "data_producao": d.isoformat(),
                         "linha": linha,
                         "turno": turno,
                         "modelo": rng.choice(MODELOS),
                         "lote_placa": lote["lote_placa"],
                         "inicio": inicio.isoformat(),
                         "fim": (inicio + timedelta(hours=8)).isoformat(),
                         "qtd_planejada": planejada,
                         "qtd_produzida": produzida,
                         "qtd_reprovada": reprovada,
                         "defeito_principal": rng.choice(DEFEITOS) if reprovada else None})
    return rows


# ---------- sujeira proposital ----------

def br_data(r, campo):
    r[campo] = date.fromisoformat(r[campo]).strftime("%d/%m/%Y")
    return r


SUJEIRA = {
    "fornecedores": [
        lambda rng, r: {**r, "nome": f"  {r['nome'].upper()} "},
        lambda rng, r: {**r, "pais": None},
        lambda rng, r: {**r, "lead_time_dias": f"{r['lead_time_dias']} dias"},
    ],
    "recebimentos": [
        lambda rng, r: {**r, "fornecedor_id": None},
        lambda rng, r: {**r, "fornecedor_id": "F99"},                          # chave órfã
        lambda rng, r: {**r, "quantidade": f"{r['quantidade']:,}".replace(",", ".")},  # "1.250"
        lambda rng, r: br_data(dict(r), "data_recebimento"),
    ],
    "producao": [
        lambda rng, r: {**r, "qtd_produzida": str(r["qtd_produzida"])},
        lambda rng, r: {**r, "qtd_reprovada": None},
        lambda rng, r: {**r, "lote_placa": "LT-00000000-F00"},                # lote órfão
        lambda rng, r: br_data(dict(r), "data_producao"),
        lambda rng, r: {**r, "operador": f"OP{rng.randint(100, 999)}"},      # schema drift
    ],
}


def atrasado(seed, row, taxa):
    """Registro retido no seu dia e entregue 2 dias depois (late arriving)."""
    return random.Random(f"{seed}-late-{next(iter(row.values()))}").random() < taxa


def gerar(d, seed=42, taxa=0.05):
    """Linhas de cada entidade no lote do dia d, já com atrasos e sujeira."""
    saida = {}
    for nome, gen in [("fornecedores", fornecedores), ("recebimentos", recebimentos), ("producao", producao)]:
        if nome == "fornecedores":  # snapshot: sempre completo, sem atraso
            rows = gen(d, seed)
        else:
            rows = ([r for r in gen(d, seed) if not atrasado(seed, r, taxa)]
                    + [r for r in gen(d - timedelta(2), seed) if atrasado(seed, r, taxa)])
        rng = random.Random(f"{seed}-sujeira-{nome}-{d}")
        sujas = []
        for r in rows:
            if rng.random() < taxa:
                r = rng.choice(SUJEIRA[nome])(rng, r)
            sujas.append(r)
            if rng.random() < taxa:
                sujas.append(dict(r))  # duplicado exato
        saida[nome] = sujas
    return saida


# ---------- serialização e envio ----------

CABECALHO = {
    "fornecedores": ["fornecedor_id", "nome", "pais", "lead_time_dias", "ativo"],
    "recebimentos": ["recebimento_id", "data_recebimento", "fornecedor_id", "lote_placa", "quantidade", "custo_unitario"],
}


def para_csv(rows, campos):
    # dia sem entregas gera arquivo só com cabeçalho, como um export real
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=campos, delimiter=";", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow({k: "" if v is None else f"{v:.2f}".replace(".", ",") if isinstance(v, float) else v
                    for k, v in r.items()})
    return buf.getvalue().encode("utf-8")


def para_jsonl(rows):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode("utf-8")


def arquivos(d, seed, taxa):
    ts = datetime.now(FUSO).strftime("%Y%m%dT%H%M%S")
    lote = gerar(d, seed, taxa)
    return {
        f"erp/fornecedores/{d}/fornecedores_{ts}.csv": para_csv(lote["fornecedores"], CABECALHO["fornecedores"]),
        f"erp/recebimentos/{d}/recebimentos_{ts}.csv": para_csv(lote["recebimentos"], CABECALHO["recebimentos"]),
        f"mes/producao/{d}/producao_{ts}.jsonl": para_jsonl(lote["producao"]),
    }


def conexao():
    env = Path(__file__).resolve().parent.parent / ".env"
    for linha in env.read_text(encoding="utf-8").splitlines():
        if linha.startswith("AIRFLOW_CONN_DATABRICKS_DEFAULT="):
            c = json.loads(linha.split("=", 1)[1].strip().strip("'"))
            return c["host"].rstrip("/"), c["password"]
    raise SystemExit("AIRFLOW_CONN_DATABRICKS_DEFAULT não encontrada no .env")


def enviar(host, token, caminho, dados):
    url = f"{host}/api/2.0/fs/files{urllib.parse.quote(f'{VOLUME}/{caminho}')}?overwrite=false"
    req = urllib.request.Request(url, data=dados, method="PUT", headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/octet-stream"})
    urllib.request.urlopen(req, timeout=60).close()


def main():
    p = argparse.ArgumentParser(description="Simulador ERP/MES da fábrica EVA")
    p.add_argument("--date", type=date.fromisoformat, default=date.today() - timedelta(1),
                   help="data de negócio (padrão: ontem)")
    p.add_argument("--local", type=Path, help="grava nesta pasta em vez de enviar ao Databricks")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--taxa-sujeira", type=float, default=0.05)
    a = p.parse_args()

    destino = conexao() if not a.local else None
    for caminho, dados in arquivos(a.date, a.seed, a.taxa_sujeira).items():
        if a.local:
            (a.local / caminho).parent.mkdir(parents=True, exist_ok=True)
            (a.local / caminho).write_bytes(dados)
        else:
            enviar(*destino, caminho, dados)
        print(f"{'local' if a.local else VOLUME}/{caminho}  ({len(dados)} bytes)")


if __name__ == "__main__":
    main()
