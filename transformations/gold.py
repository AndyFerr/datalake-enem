#!/usr/bin/env python3
"""
Cria a camada gold a partir da silver: uma tabela para cada pergunta.

Uso:
    python transformations/gold.py --edicao 2024
    python transformations/gold.py --edicao 2024 --force
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from silver import (  # noqa: E402
    FONTE, cliente_s3, conectar_controle, conectar_motor, config_s3,
    fechar_carga, garantir_bucket, limpar_prefixo,
)

# válido: fez as quatro provas e tem nota de redação
SQL_BASE = """
CREATE OR REPLACE TEMP TABLE base AS
SELECT *,
       CASE WHEN valido
            THEN (nu_nota_cn + nu_nota_ch + nu_nota_lc + nu_nota_mt
                  + nu_nota_redacao) / 5
       END AS nota_geral
FROM (
    SELECT CAST(nu_ano AS INTEGER) AS nu_ano,
           co_uf_esc, sg_uf_esc, tp_dependencia_adm_esc,
           co_uf_prova, sg_uf_prova, co_municipio_prova, no_municipio_prova,
           tp_presenca_cn, tp_presenca_ch, tp_presenca_lc, tp_presenca_mt,
           nu_nota_cn, nu_nota_ch, nu_nota_lc, nu_nota_mt, nu_nota_redacao,
           coalesce(tp_presenca_cn = 1 AND tp_presenca_ch = 1
                    AND tp_presenca_lc = 1 AND tp_presenca_mt = 1
                    AND nu_nota_redacao IS NOT NULL, false) AS valido
    FROM read_parquet('{silver}**/*.parquet', hive_partitioning = true)
)
"""


def regiao(co_uf: str) -> str:
    # o primeiro número do código da UF indica a região
    return (f"CASE left({co_uf}, 1) WHEN '1' THEN 'Norte' WHEN '2' THEN 'Nordeste' "
            f"WHEN '3' THEN 'Sudeste' WHEN '4' THEN 'Sul' "
            f"WHEN '5' THEN 'Centro-Oeste' END")


# guarda a soma também, para poder juntar grupos depois
MEDIDAS = """
    count(*) FILTER (WHERE valido)                AS qt_validos,
    sum(nota_geral)                               AS soma_nota_geral,
    avg(nota_geral)                               AS media_geral,
    avg(nu_nota_cn) FILTER (WHERE valido)         AS media_cn,
    avg(nu_nota_ch) FILTER (WHERE valido)         AS media_ch,
    avg(nu_nota_lc) FILTER (WHERE valido)         AS media_lc,
    avg(nu_nota_mt) FILTER (WHERE valido)         AS media_mt,
    avg(nu_nota_redacao) FILTER (WHERE valido)    AS media_redacao
"""

SQL_UF_REDE = f"""
SELECT nu_ano,
       {regiao('co_uf_esc')} AS no_regiao,
       sg_uf_esc,
       CASE WHEN tp_dependencia_adm_esc = 4 THEN 'Privada' ELSE 'Pública' END AS rede,
       CASE tp_dependencia_adm_esc WHEN 1 THEN 'Federal' WHEN 2 THEN 'Estadual'
            WHEN 3 THEN 'Municipal' WHEN 4 THEN 'Privada' END AS dependencia_adm,
       count(*) AS qt_inscritos,
       {MEDIDAS}
FROM base
WHERE tp_dependencia_adm_esc IS NOT NULL
GROUP BY ALL
ORDER BY sg_uf_esc, dependencia_adm
"""

# dia 1: Linguagens, Humanas e redação. dia 2: Natureza e Matemática
SQL_AUSENCIA = f"""
SELECT nu_ano, no_regiao, sg_uf_prova, dia,
       count(*)                              AS qt_inscritos,
       count(*) FILTER (WHERE presenca = 1)  AS qt_presentes,
       count(*) FILTER (WHERE presenca = 0)  AS qt_ausentes,
       count(*) FILTER (WHERE presenca = 2)  AS qt_eliminados,
       100.0 * count(*) FILTER (WHERE presenca = 0) / count(*) AS pc_ausencia
FROM (
    SELECT nu_ano, {regiao('co_uf_prova')} AS no_regiao, sg_uf_prova,
           1 AS dia, tp_presenca_lc AS presenca
    FROM base
    UNION ALL
    SELECT nu_ano, {regiao('co_uf_prova')}, sg_uf_prova, 2, tp_presenca_mt
    FROM base
)
GROUP BY ALL
ORDER BY sg_uf_prova, dia
"""

SQL_MUNICIPIO = f"""
SELECT nu_ano,
       {regiao('co_uf_prova')} AS no_regiao,
       sg_uf_prova,
       co_municipio_prova,
       no_municipio_prova,
       count(*) AS qt_inscritos,
       {MEDIDAS}
FROM base
GROUP BY ALL
ORDER BY co_municipio_prova
"""

TABELAS = {
    "desempenho_uf_rede": {
        "sql": SQL_UF_REDE,
        "grao": "nu_ano, sg_uf_esc, dependencia_adm",
        "esperado": "SELECT count(tp_dependencia_adm_esc) FROM base",
    },
    "ausencia_uf_dia": {
        "sql": SQL_AUSENCIA,
        "grao": "nu_ano, sg_uf_prova, dia",
        "esperado": "SELECT 2 * count(*) FROM base",
    },
    "desempenho_municipio": {
        "sql": SQL_MUNICIPIO,
        "grao": "nu_ano, co_municipio_prova",
        "esperado": "SELECT count(*) FROM base",
    },
}


def ultima_carga_silver(con, edicao: str):
    return con.execute(
        """
        SELECT id_carga, objeto_destino, hash_sha256, linhas
        FROM controle_cargas
        WHERE camada = 'silver' AND status = 'SUCESSO' AND edicao = ?
          AND objeto_destino LIKE '%/tabela=resultados/'
        ORDER BY id_carga DESC
        LIMIT 1
        """,
        [edicao],
    ).fetchone()


def gold_ja_feita(con, destino: str, id_silver: int) -> bool:
    return con.execute(
        """
        SELECT count(*) FROM controle_cargas
        WHERE camada = 'gold' AND status = 'SUCESSO'
          AND objeto_destino = ? AND mensagem LIKE ?
        """,
        [destino, f"silver={id_silver};%"],
    ).fetchone()[0] > 0


def abrir_carga(con, edicao: str, origem: str, tabela: str, hash_origem: str) -> int:
    return con.execute(
        """
        INSERT INTO controle_cargas
            (fonte, edicao, camada, url_origem, arquivo, hash_sha256,
             dt_inicio, status)
        VALUES (?, ?, 'gold', ?, ?, ?, ?, 'EM_ANDAMENTO')
        RETURNING id_carga
        """,
        [FONTE, edicao, origem, tabela, hash_origem, datetime.now(timezone.utc)],
    ).fetchone()[0]


def marcar_substituidas(con, destino: str, id_atual: int) -> None:
    con.execute(
        """
        UPDATE controle_cargas
        SET status = 'SUBSTITUIDA',
            mensagem = concat(coalesce(mensagem, ''), ' | substituída pela carga ',
                              CAST(? AS VARCHAR))
        WHERE camada = 'gold' AND status = 'SUCESSO'
          AND objeto_destino = ? AND id_carga <> ?
        """,
        [id_atual, destino, id_atual],
    )


def conferir(motor, tabela: str) -> int:
    # não pode ter linha repetida e o total tem que bater com a silver
    regra = TABELAS[tabela]
    linhas, inscritos = motor.execute(
        "SELECT count(*), sum(qt_inscritos) FROM resultado").fetchone()
    chaves = motor.execute(
        f"SELECT count(*) FROM (SELECT DISTINCT {regra['grao']} FROM resultado)"
    ).fetchone()[0]
    esperado = motor.execute(regra["esperado"]).fetchone()[0]

    if linhas == 0:
        raise ValueError("a tabela ficou vazia")
    if chaves != linhas:
        raise ValueError(f"grão repetido: {linhas} linhas e {chaves} chaves")
    if inscritos != esperado:
        raise ValueError(f"total de inscritos {inscritos}, esperado {esperado}")
    print(f"  {linhas:,} linhas, grão único, {inscritos:,} inscritos (bate com a silver)")
    return linhas


def processar_tabela(con, motor, s3, args, tabela: str, silver) -> bool:
    id_silver, origem, hash_origem, _ = silver
    prefixo = f"enem/edicao={args.edicao}/tabela={tabela}/"
    destino = f"s3://{args.bucket_gold}/{prefixo}"
    id_carga = abrir_carga(con, args.edicao, origem, tabela, hash_origem)
    print(f"\n[carga {id_carga}] {tabela}: silver {id_silver} -> {destino}")

    try:
        motor.execute(
            f"CREATE OR REPLACE TEMP TABLE resultado AS "
            f"SELECT *, CAST({id_silver} AS BIGINT) AS _id_carga_silver, "
            f"CAST({id_carga} AS BIGINT) AS _id_carga, now() AS _dt_carga "
            f"FROM ({TABELAS[tabela]['sql']})")
        linhas = conferir(motor, tabela)

        limpar_prefixo(s3, args.bucket_gold, prefixo)
        marcar_substituidas(con, destino, id_carga)
        motor.execute(
            f"COPY resultado TO '{destino}part-{id_carga:05d}.parquet' "
            f"(FORMAT parquet, COMPRESSION zstd)")

        fechar_carga(con, id_carga, "SUCESSO", objeto_destino=destino,
                     linhas=linhas, mensagem=f"silver={id_silver}; totais conferidos")
        return True
    except Exception as exc:
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"  FALHOU: {exc}", file=sys.stderr)
        return False


def main() -> int:
    p = argparse.ArgumentParser(description="Transformação silver -> gold.")
    p.add_argument("--edicao", required=True)
    p.add_argument("--bucket-gold", default="gold")
    p.add_argument("--db", default="metadados/controle.duckdb")
    p.add_argument("--force", action="store_true",
                   help="refaz mesmo se esta silver já tiver virado gold")
    args = p.parse_args()

    cfg = config_s3()
    con = conectar_controle(Path(args.db))
    try:
        silver = ultima_carga_silver(con, args.edicao)
        if silver is None:
            print(f"nenhuma carga silver de resultados para {args.edicao}; "
                  f"rode antes transformations/silver.py --edicao {args.edicao}",
                  file=sys.stderr)
            return 1

        base_destino = f"s3://{args.bucket_gold}/enem/edicao={args.edicao}"
        pendentes = [
            t for t in TABELAS
            if args.force
            or not gold_ja_feita(con, f"{base_destino}/tabela={t}/", silver[0])
        ]
        if not pendentes:
            print("nada a fazer; use --force para refazer")
            return 0

        try:
            s3 = cliente_s3(cfg)
            garantir_bucket(s3, args.bucket_gold)
            motor = conectar_motor(cfg)
            print(f"lendo a silver (carga {silver[0]}), pode levar cerca de um minuto")
            motor.execute(SQL_BASE.format(silver=silver[1]))
            lidas = motor.execute("SELECT count(*) FROM base").fetchone()[0]
            if lidas != silver[3]:
                raise ValueError(f"li {lidas} linhas, o controle diz {silver[3]}")
        except Exception as exc:
            print(f"FALHOU ao ler a silver: {exc}", file=sys.stderr)
            print("o RustFS está no ar? confira com: docker compose ps",
                  file=sys.stderr)
            return 1

        ok = [processar_tabela(con, motor, s3, args, t, silver) for t in pendentes]
        print(f"\ngold: {sum(ok)} de {len(ok)} tabelas geradas")
        return 0 if all(ok) else 1
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
