import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "simulator"))
import simulator as s  # noqa: E402

D = date(2026, 12, 16)


def test_simulator():
    # reproduzível: mesma data + seed = mesmo lote
    assert s.gerar(D) == s.gerar(D)

    # todo lote de produção limpo existe nos recebimentos dos 5 dias anteriores
    recebidos = {r["lote_placa"] for k in range(1, 6) for r in s.recebimentos(D - timedelta(k), 42)}
    assert {r["lote_placa"] for r in s.producao(D, 42)} <= recebidos

    # atrasado: sai do lote do seu dia e aparece 2 dias depois
    limpos = s.recebimentos(D, 42)
    retidos = [r for r in limpos if s.atrasado(42, r, 0.5)]
    ids = lambda d: {r["recebimento_id"] for r in s.gerar(d, taxa=0.5)["recebimentos"] if r["recebimento_id"]}
    for r in retidos:
        assert r["recebimento_id"] not in ids(D)
        assert r["recebimento_id"] in ids(D + timedelta(2))

    # formato ERP: ';' e decimal com vírgula
    csv = s.para_csv([{"a": 1, "b": 312.5, "c": None}], ["a", "b", "c"]).decode()
    assert csv == "a;b;c\n1;312,50;\n"


if __name__ == "__main__":
    test_simulator()
    print("ok")
