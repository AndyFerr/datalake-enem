#!/usr/bin/env python3
"""
Transformação bronze -> silver dos microdados do ENEM.

A silver é a primeira camada TRATADA. Para cada tabela do bronze
(participantes, resultados, itens_prova):

  - renomeia as colunas para snake_case minúsculo (prefixos do INEP mantidos)
  - converte os tipos conforme silver_schema.py; string vazia vira NULL antes
    do cast, e valores que não convertem viram NULL e são contados
  - remove duplicatas pela chave da tabela
  - mantém _id_carga_bronze e acrescenta _id_carga e _dt_carga da silver
  - grava Parquet em silver/enem/edicao=<ano>/tabela=<tabela>/, particionado
    por sg_uf_prova quando a tabela tem essa coluna
  - registra uma carga por tabela na tabela de controle (camada = 'silver')

O DuckDB lê o bronze e grava a silver direto no object storage (httpfs).

Uso:
    python transformations/silver.py --edicao 2024
    python transformations/silver.py --edicao 2024 --force
    python transformations/silver.py --edicao 2024 --tabela resultados

Variáveis de ambiente: as mesmas do ingest_enem.py.
"""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import boto3
import duckdb
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent))
from silver_schema import TABELAS  # noqa: E402

FONTE = "INEP - Microdados do ENEM"

DDL = """
CREATE SEQUENCE IF NOT EXISTS seq_carga START 1;
CREATE TABLE IF NOT EXISTS controle_cargas (
    id_carga        BIGINT PRIMARY KEY DEFAULT nextval('seq_carga'),
    fonte           VARCHAR   NOT NULL,
    edicao          VARCHAR,
    camada          VARCHAR   NOT NULL,
    url_origem      VARCHAR,
    arquivo         VARCHAR   NOT NULL,
    objeto_destino  VARCHAR,
    hash_sha256     VARCHAR,
    bytes           BIGINT,
    linhas          BIGINT,
    dt_inicio       TIMESTAMP NOT NULL,
    dt_fim          TIMESTAMP,
    status          VARCHAR   NOT NULL,  -- ... | SUBSTITUIDA
    mensagem        VARCHAR
);
"""


# --------------------------------------------------------------------------
# tabela de controle
# --------------------------------------------------------------------------
def conectar_controle(db_path: Path) -> duckdb.DuckDBPyConnection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    con.execute(DDL)
    return con


def ultima_carga_bronze(con, edicao: str, tabela: str):
    """A carga bronze mais recente e bem-sucedida daquela tabela."""
    return con.execute(
        """
        SELECT id_carga, objeto_destino, hash_sha256, arquivo, linhas
        FROM controle_cargas
        WHERE camada = 'bronze' AND status = 'SUCESSO' AND edicao = ?
          AND objeto_destino LIKE ?
        ORDER BY id_carga DESC
        LIMIT 1
        """,
        [edicao, f"%/tabela={tabela}/"],
    ).fetchone()


def silver_ja_feito(con, id_bronze: int, hash_origem: str) -> str | None:
    """Esta carga bronze (pelo id e pelo hash do zip) já virou silver?"""
    row = con.execute(
        """
        SELECT objeto_destino
        FROM controle_cargas
        WHERE camada = 'silver' AND status = 'SUCESSO'
          AND hash_sha256 = ? AND mensagem LIKE ?
        LIMIT 1
        """,
        [hash_origem, f"bronze={id_bronze};%"],
    ).fetchone()
    return row[0] if row else None


def abrir_carga(con, edicao: str, origem: str, arquivo: str, hash_origem: str) -> int:
    return con.execute(
        """
        INSERT INTO controle_cargas
            (fonte, edicao, camada, url_origem, arquivo, hash_sha256,
             dt_inicio, status)
        VALUES (?, ?, 'silver', ?, ?, ?, ?, 'EM_ANDAMENTO')
        RETURNING id_carga
        """,
        [FONTE, edicao, origem, arquivo, hash_origem, datetime.now(timezone.utc)],
    ).fetchone()[0]


def fechar_carga(con, id_carga: int, status: str, **campos) -> None:
    campos["status"] = status
    campos["dt_fim"] = datetime.now(timezone.utc)
    sets = ", ".join(f"{k} = ?" for k in campos)
    con.execute(
        f"UPDATE controle_cargas SET {sets} WHERE id_carga = ?",
        [*campos.values(), id_carga],
    )


def marcar_substituidas(con, edicao: str, destino: str, id_atual: int) -> int:
    """Cargas silver anteriores da mesma tabela deixam de existir no lake."""
    return len(con.execute(
        """
        UPDATE controle_cargas
        SET status = 'SUBSTITUIDA',
            mensagem = concat(coalesce(mensagem, ''), ' | substituída pela carga ',
                              CAST(? AS VARCHAR))
        WHERE camada = 'silver' AND status = 'SUCESSO'
          AND edicao = ? AND objeto_destino = ? AND id_carga <> ?
        RETURNING id_carga
        """,
        [id_atual, edicao, destino, id_atual],
    ).fetchall())


# --------------------------------------------------------------------------
# object storage
# --------------------------------------------------------------------------
def config_s3() -> dict:
    return {
        "endpoint": os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
        "access": os.environ.get("S3_ACCESS_KEY", "rustfsadmin"),
        "secret": os.environ.get("S3_SECRET_KEY", "rustfssecret123456"),
        "region": os.environ.get("S3_REGION", "us-east-1"),
    }


def cliente_s3(cfg: dict):
    return boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access"],
        aws_secret_access_key=cfg["secret"],
        region_name=cfg["region"],
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_supported",
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def garantir_bucket(s3, bucket: str) -> None:
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=bucket)
        print(f"  bucket '{bucket}' criado")


def limpar_prefixo(s3, bucket: str, prefixo: str) -> int:
    """Apaga o conteúdo anterior da tabela. A silver é derivada: regravar é seguro."""
    apagados = 0
    paginas = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefixo)
    for pagina in paginas:
        objetos = [{"Key": o["Key"]} for o in pagina.get("Contents", [])]
        if objetos:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objetos})
            apagados += len(objetos)
    return apagados


def conectar_motor(cfg: dict) -> duckdb.DuckDBPyConnection:
    """DuckDB em memória (com spill em disco) falando S3 com o RustFS."""
    url = urlparse(cfg["endpoint"])
    motor = duckdb.connect()
    motor.execute(f"SET temp_directory = '{Path(tempfile.gettempdir()) / 'duckdb_silver'}'")
    motor.execute("SET preserve_insertion_order = false")
    motor.execute("INSTALL httpfs; LOAD httpfs;")
    def lit(valor: str) -> str:
        return "'" + valor.replace("'", "''") + "'"

    motor.execute(f"""
        CREATE OR REPLACE SECRET lake (
            TYPE s3,
            KEY_ID {lit(cfg["access"])},
            SECRET {lit(cfg["secret"])},
            REGION {lit(cfg["region"])},
            ENDPOINT {lit(url.netloc)},
            URL_STYLE 'path',
            USE_SSL {"true" if url.scheme == "https" else "false"}
        )
    """)
    return motor


# --------------------------------------------------------------------------
# SQL da transformação
# --------------------------------------------------------------------------
def q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def expr_limpa(original: str) -> str:
    """Texto do bronze sem espaços nas pontas; string vazia vira NULL."""
    return f"NULLIF(trim({q(original)}), '')"


def expr_tipada(original: str, tipo: str) -> str:
    if tipo == "VARCHAR":
        return expr_limpa(original)
    return f"TRY_CAST({expr_limpa(original)} AS {tipo})"


def sql_falhas(colunas, origem: str) -> str:
    """Uma linha com, por coluna não-texto, quantos valores não converteram."""
    partes = [
        f"count(*) FILTER (WHERE {expr_limpa(o)} IS NOT NULL "
        f"AND {expr_tipada(o, t)} IS NULL) AS {q(n)}"
        for o, n, t in colunas if t != "VARCHAR"
    ]
    return f"SELECT count(*) AS __linhas, {', '.join(partes)} FROM {origem}"


def sql_silver(colunas, chave, origem: str, id_carga: int, dt_carga: str) -> str:
    selecao = ",\n        ".join(
        f"{expr_tipada(o, t)} AS {q(n)}" for o, n, t in colunas)
    particao = ", ".join(q(c) for c in chave)
    return f"""
    SELECT * EXCLUDE (__ordem)
    FROM (
        SELECT
        {selecao},
        CAST(_id_carga AS BIGINT) AS _id_carga_bronze,
        CAST({id_carga} AS BIGINT) AS _id_carga,
        TIMESTAMPTZ '{dt_carga}' AS _dt_carga,
        _id_carga AS __ordem
        FROM {origem}
    )
    QUALIFY row_number() OVER (PARTITION BY {particao} ORDER BY __ordem) = 1
    """


# --------------------------------------------------------------------------
def processar_tabela(con, motor, s3, args, tabela: str) -> str:
    """Devolve 'ok', 'nada' ou 'erro'."""
    esquema = TABELAS[tabela]
    colunas, chave, part = esquema["colunas"], esquema["chave"], esquema["particao"]

    bronze = ultima_carga_bronze(con, args.edicao, tabela)
    if bronze is None:
        print(f"\n{tabela}: nenhuma carga bronze bem-sucedida; "
              f"rode antes transformations/bronze.py --edicao {args.edicao}",
              file=sys.stderr)
        return "erro"
    id_bronze, objeto_bronze, hash_origem, arquivo, linhas_bronze_ctl = bronze

    anterior = silver_ja_feito(con, id_bronze, hash_origem)
    if anterior and not args.force:
        print(f"\n{tabela}: bronze {id_bronze} já virou silver em {anterior}; "
              "nada a fazer")
        return "nada"

    prefixo = f"enem/edicao={args.edicao}/tabela={tabela}/"
    destino = f"s3://{args.bucket_silver}/{prefixo}"
    id_carga = abrir_carga(con, args.edicao, objeto_bronze, arquivo, hash_origem)
    print(f"\n[carga {id_carga}] {tabela}: bronze {id_bronze} -> {destino}")

    try:
        origem = (f"read_parquet('{objeto_bronze}*.parquet', "
                  f"hive_partitioning = false)")

        # 1. falhas de conversão, coluna a coluna
        res = motor.execute(sql_falhas(colunas, origem))
        nomes = [d[0] for d in res.description]
        valores = res.fetchone()
        linhas_bronze = valores[0]
        falhas = {n: v for n, v in zip(nomes[1:], valores[1:]) if v}
        print(f"  bronze: {linhas_bronze:,} linhas"
              + (f" (controle diz {linhas_bronze_ctl:,})"
                 if linhas_bronze_ctl not in (None, linhas_bronze) else ""))
        print(f"  falhas de conversão: {falhas or 'nenhuma'}")

        # 2. regrava a tabela
        apagados = limpar_prefixo(s3, args.bucket_silver, prefixo)
        substituidas = marcar_substituidas(con, args.edicao, destino, id_carga)
        if apagados or substituidas:
            print(f"  {apagados} objetos anteriores removidos"
                  f" ({substituidas} cargas marcadas como SUBSTITUIDA)")

        dt_carga = datetime.now(timezone.utc).isoformat()
        opcoes = "FORMAT parquet, COMPRESSION zstd"
        if part:
            opcoes += f", PARTITION_BY ({q(part)}), OVERWRITE_OR_IGNORE true"
            alvo = destino.rstrip("/")
        else:
            alvo = f"{destino}part-{id_carga:05d}.parquet"
        motor.execute(
            f"COPY ({sql_silver(colunas, chave, origem, id_carga, dt_carga)}) "
            f"TO '{alvo}' ({opcoes})")

        # 3. confere o que foi gravado
        linhas = motor.execute(
            f"SELECT count(*) FROM read_parquet('{destino}**/*.parquet', "
            f"hive_partitioning = {'true' if part else 'false'})").fetchone()[0]
        duplicatas = linhas_bronze - linhas
        print(f"  silver: {linhas:,} linhas ({duplicatas:,} duplicatas removidas)")

        mensagem = (f"bronze={id_bronze}; linhas_bronze={linhas_bronze}; "
                    f"duplicatas={duplicatas}")
        if falhas:
            mensagem += "; falhas_cast=" + ", ".join(
                f"{n}={v}" for n, v in falhas.items())
        fechar_carga(con, id_carga, "SUCESSO", objeto_destino=destino,
                     linhas=linhas, mensagem=mensagem)
        return "ok"

    except (ClientError, BotoCoreError) as exc:
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"\n  FALHOU ao falar com o armazenamento: {exc}", file=sys.stderr)
        print("  o RustFS está no ar? confira com: docker compose ps", file=sys.stderr)
        return "erro"

    except Exception as exc:  # noqa: BLE001
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"\n  FALHOU: {exc}", file=sys.stderr)
        return "erro"


def main() -> int:
    p = argparse.ArgumentParser(description="Transformação bronze -> silver.")
    p.add_argument("--edicao", required=True)
    p.add_argument("--tabela", choices=sorted(TABELAS), action="append",
                   help="só esta tabela (pode repetir); default: todas")
    p.add_argument("--bucket-silver", default="silver")
    p.add_argument("--db", default="metadados/controle.duckdb")
    p.add_argument("--force", action="store_true",
                   help="refaz mesmo se este bronze já tiver virado silver")
    args = p.parse_args()

    cfg = config_s3()
    con = conectar_controle(Path(args.db))
    try:
        try:
            s3 = cliente_s3(cfg)
            garantir_bucket(s3, args.bucket_silver)
        except (ClientError, BotoCoreError) as exc:
            print(f"FALHOU ao falar com o armazenamento: {exc}", file=sys.stderr)
            print("o RustFS está no ar? confira com: docker compose ps",
                  file=sys.stderr)
            return 1

        motor = conectar_motor(cfg)
        resultados = {t: processar_tabela(con, motor, s3, args, t)
                      for t in (args.tabela or TABELAS)}
        motor.close()

        if all(r == "nada" for r in resultados.values()):
            print("\nnada a fazer; use --force para refazer")
        print(f"\nsilver: {resultados}")
        return 1 if "erro" in resultados.values() else 0
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
