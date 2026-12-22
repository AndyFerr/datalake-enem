#!/usr/bin/env python3
"""
Roda as consultas desta pasta e mostra os resultados.

Uso:
    python consultas/executar.py                 # todas
    python consultas/executar.py 04              # só as que começam com 04
"""

import sys
from pathlib import Path

PASTA = Path(__file__).resolve().parent
GOLD = "s3://gold/enem/edicao=2024"
TABELAS = ["desempenho_uf_rede", "ausencia_uf_dia", "desempenho_municipio"]
sys.path.insert(0, str(PASTA.parent / "transformations"))
from silver import conectar_motor, config_s3  # noqa: E402


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    filtro = sys.argv[1] if len(sys.argv) > 1 else ""
    arquivos = sorted(PASTA.glob(f"{filtro}*.sql"))
    if not arquivos:
        print(f"nenhuma consulta começa com '{filtro}'", file=sys.stderr)
        return 1

    motor = conectar_motor(config_s3())
    # dá um nome para cada tabela da gold, para o SQL ficar mais curto
    for tabela in TABELAS:
        motor.execute(f"CREATE VIEW {tabela} AS SELECT * FROM "
                      f"read_parquet('{GOLD}/tabela={tabela}/*.parquet')")

    for arquivo in arquivos:
        sql = arquivo.read_text(encoding="utf-8")
        print(f"\n{arquivo.name}")
        print(sql.splitlines()[0].removeprefix("-- "))
        motor.sql(sql).show(max_rows=50, max_width=200)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
