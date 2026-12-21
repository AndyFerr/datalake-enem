#!/usr/bin/env python3
"""
Transformação raw -> bronze dos microdados do ENEM.

O bronze é a primeira representação TABULAR do dado. Ele não trata nada:

  - lê cada CSV de dados (pasta DADOS/) de dentro do zip que está na camada raw
  - mantém todas as colunas, todas as linhas e tudo como texto
  - acrescenta apenas colunas de rastreabilidade
  - grava em Parquet, em lotes, na camada bronze, uma partição por CSV:
      bronze/enem/edicao=<ano>/tabela=<nome do csv sem o ano>/
  - registra uma carga por CSV na tabela de controle, com a contagem de linhas

A partir de 2024 o INEP separa os microdados em dois arquivos sem chave de
ligação (LGPD): PARTICIPANTES_<ano>.csv e RESULTADOS_<ano>.csv. Por isso o
bronze processa todos os CSVs de dados, e não só o maior.

Uso:
    python transformations/bronze.py --edicao 2024
    python transformations/bronze.py --edicao 2024 --force

Variáveis de ambiente: as mesmas do ingest_enem.py.
"""

from __future__ import annotations

import argparse
import codecs
import hashlib
import os
import re
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

FONTE = "INEP - Microdados do ENEM"
CHUNK = 8 * 1024 * 1024
SEPARADOR = ";"
ENCODING = "latin-1"
COMPRESSAO = "zstd"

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


def ultima_carga_raw(con, edicao: str):
    """A carga raw mais recente e bem-sucedida da edição pedida."""
    return con.execute(
        """
        SELECT id_carga, objeto_destino, hash_sha256, arquivo
        FROM controle_cargas
        WHERE camada = 'raw' AND status = 'SUCESSO' AND edicao = ?
        ORDER BY id_carga DESC
        LIMIT 1
        """,
        [edicao],
    ).fetchone()


def bronze_ja_feito(con, hash_origem: str, nome_csv: str) -> str | None:
    """Este CSV, deste zip (pelo hash), já virou bronze?"""
    row = con.execute(
        """
        SELECT objeto_destino
        FROM controle_cargas
        WHERE camada = 'bronze' AND status = 'SUCESSO'
          AND hash_sha256 = ? AND arquivo = ?
        LIMIT 1
        """,
        [hash_origem, nome_csv],
    ).fetchone()
    return row[0] if row else None


def marcar_substituidas(con, edicao: str, nome_csv: str, id_atual: int) -> int:
    """
    Quando reescrevemos a partição de uma tabela, as cargas bronze anteriores
    daquele mesmo CSV deixam de corresponder a arquivos existentes. Marcar evita
    que a tabela de controle aponte para objetos que já foram apagados.
    """
    return len(con.execute(
        """
        UPDATE controle_cargas
        SET status = 'SUBSTITUIDA',
            mensagem = concat(coalesce(mensagem, ''), ' | substituída pela carga ',
                              CAST(? AS VARCHAR))
        WHERE camada = 'bronze' AND status = 'SUCESSO'
          AND edicao = ? AND arquivo = ? AND id_carga <> ?
        RETURNING id_carga
        """,
        [id_atual, edicao, nome_csv, id_atual],
    ).fetchall())


def marcar_legado_substituido(con, edicao: str, ids_novos: list[int]) -> int:
    """
    Cargas bronze de antes da separação por tabela registravam o nome do zip em
    'arquivo' e gravavam direto em edicao=<ano>/, sem 'tabela='. Quando esses
    objetos são apagados, as linhas correspondentes viram SUBSTITUIDA.
    """
    return len(con.execute(
        """
        UPDATE controle_cargas
        SET status = 'SUBSTITUIDA',
            mensagem = concat(coalesce(mensagem, ''), ' | substituída pelas cargas ',
                              ?)
        WHERE camada = 'bronze' AND status = 'SUCESSO'
          AND edicao = ? AND lower(arquivo) NOT LIKE '%.csv'
        RETURNING id_carga
        """,
        [", ".join(map(str, ids_novos)), edicao],
    ).fetchall())


def abrir_carga(con, edicao: str, origem: str, arquivo: str, hash_origem: str) -> int:
    return con.execute(
        """
        INSERT INTO controle_cargas
            (fonte, edicao, camada, url_origem, arquivo, hash_sha256,
             dt_inicio, status)
        VALUES (?, ?, 'bronze', ?, ?, ?, ?, 'EM_ANDAMENTO')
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


# --------------------------------------------------------------------------
# object storage
# --------------------------------------------------------------------------
def cliente_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "rustfsadmin"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "rustfssecret123456"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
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


def limpar_prefixo(s3, bucket: str, prefixo: str, so_legado: bool = False) -> int:
    """
    Apaga o conteúdo anterior da partição. O bronze é derivado: regravar é seguro.
    Com so_legado=True apaga apenas os objetos gravados direto no prefixo da
    edição, fora de qualquer 'tabela=' (layout antigo, de um CSV só).
    """
    apagados = 0
    paginas = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefixo)
    for pagina in paginas:
        objetos = [{"Key": o["Key"]} for o in pagina.get("Contents", [])
                   if not so_legado
                   or not o["Key"][len(prefixo):].startswith("tabela=")]
        if objetos:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objetos})
            apagados += len(objetos)
    return apagados


def sha256_do_arquivo(caminho: Path) -> str:
    sha = hashlib.sha256()
    with open(caminho, "rb") as fh:
        for bloco in iter(lambda: fh.read(CHUNK), b""):
            sha.update(bloco)
    return sha.hexdigest()


def garantir_local(s3, objeto: str, hash_esperado: str, tmp: Path) -> Path:
    """
    Devolve o caminho local do zip da camada raw.
    Reaproveita a cópia em tmp/ só se o hash bater; senão baixa do lake.
    O raw é a fonte da verdade, tmp/ é cache.
    """
    bucket, chave = objeto.removeprefix("s3://").split("/", 1)
    local = tmp / Path(chave).name

    if local.exists() and sha256_do_arquivo(local) == hash_esperado:
        print(f"  usando cópia local {local} (hash confere)")
        return local

    tmp.mkdir(parents=True, exist_ok=True)
    print(f"  baixando {objeto}")
    s3.download_file(bucket, chave, str(local))

    obtido = sha256_do_arquivo(local)
    if obtido != hash_esperado:
        raise IOError(f"hash divergente: esperava {hash_esperado[:16]}, "
                      f"veio {obtido[:16]}")
    return local


# --------------------------------------------------------------------------
# leitura do CSV dentro do zip
# --------------------------------------------------------------------------
def nome_tabela(nome_csv: str, edicao: str) -> str:
    """'DADOS/PARTICIPANTES_2024.csv' -> 'participantes'."""
    base = Path(nome_csv).stem.lower()
    base = re.sub(rf"[_-]?{re.escape(edicao)}$", "", base)
    return re.sub(r"[^a-z0-9_]+", "_", base).strip("_")


def achar_csvs(caminho_zip: Path, edicao: str) -> list[tuple[str, str]]:
    """
    Os CSVs de dados do pacote: os que estão dentro de uma pasta DADOS/,
    ignorando dicionário e leia-me. Devolve [(caminho no zip, tabela), ...].
    """
    def eh_dado(nome: str) -> bool:
        partes = [p.lower() for p in nome.split("/")]
        arquivo = partes[-1]
        return (arquivo.endswith(".csv")
                and "dados" in partes[:-1]
                and "dicion" not in arquivo
                and "leia" not in arquivo)

    with zipfile.ZipFile(caminho_zip) as z:
        csvs = [i for i in z.infolist() if not i.is_dir() and eh_dado(i.filename)]
    if not csvs:
        raise FileNotFoundError("nenhum .csv de dados (pasta DADOS/) dentro do zip")

    saida = []
    for info in sorted(csvs, key=lambda i: i.filename):
        tabela = nome_tabela(info.filename, edicao)
        print(f"  csv: {info.filename} -> tabela={tabela} "
              f"({info.file_size/1e6:,.1f} MB descompactado)")
        saida.append((info.filename, tabela))

    tabelas = [t for _, t in saida]
    if len(set(tabelas)) != len(tabelas):
        raise ValueError(f"dois CSVs dariam a mesma tabela: {tabelas}")
    return saida


def ler_cabecalho(caminho_zip: Path, nome_csv: str) -> list[str]:
    with zipfile.ZipFile(caminho_zip) as z, z.open(nome_csv) as fh:
        linha = fh.readline().decode(ENCODING).rstrip("\r\n")
    colunas = [c.strip().strip('"') for c in linha.split(SEPARADOR)]
    print(f"  {len(colunas)} colunas no cabeçalho")
    return colunas


def abrir_leitor(caminho_zip: Path, nome_csv: str, colunas: list[str], bloco: int):
    """
    Leitor em lotes. O arquivo é latin-1 e o pyarrow só lê UTF-8, então o
    codecs.EncodedFile transcodifica no caminho, sem materializar o arquivo.
    Todas as colunas são forçadas a texto: nada de inferência no bronze.
    """
    z = zipfile.ZipFile(caminho_zip)
    bruto = z.open(nome_csv)
    fluxo = codecs.EncodedFile(bruto, "utf-8", ENCODING)
    leitor = pacsv.open_csv(
        fluxo,
        read_options=pacsv.ReadOptions(block_size=bloco),
        parse_options=pacsv.ParseOptions(delimiter=SEPARADOR),
        convert_options=pacsv.ConvertOptions(
            column_types={c: pa.string() for c in colunas},
            strings_can_be_null=False,
        ),
    )
    return z, leitor


# --------------------------------------------------------------------------
def processar_csv(con, s3, args, local: Path, nome_csv: str, tabela: str,
                  objeto_raw: str, hash_raw: str) -> int | None:
    """
    Converte um CSV do zip em uma partição do bronze e registra a carga.
    Devolve o id_carga se deu certo, None se falhou (a falha fica registrada).
    """
    arquivo = Path(nome_csv).name
    prefixo = f"enem/edicao={args.edicao}/tabela={tabela}/"
    id_carga = abrir_carga(con, args.edicao, objeto_raw, arquivo, hash_raw)
    print(f"\n[carga {id_carga}] {arquivo} -> s3://{args.bucket_bronze}/{prefixo}")

    escritor = None
    parte_local = None
    try:
        colunas = ler_cabecalho(local, nome_csv)

        apagados = limpar_prefixo(s3, args.bucket_bronze, prefixo)
        substituidas = marcar_substituidas(con, args.edicao, arquivo, id_carga)
        if apagados or substituidas:
            print(f"  {apagados} objetos anteriores removidos da partição"
                  f" ({substituidas} cargas marcadas como SUBSTITUIDA)")

        dt_carga = datetime.now(timezone.utc)
        saida = Path(args.tmp) / "bronze_parts"
        saida.mkdir(parents=True, exist_ok=True)

        total_linhas = 0
        linhas_na_parte = 0
        n_parte = 0
        enviados = []

        def fechar_parte():
            nonlocal escritor, parte_local, linhas_na_parte
            if escritor is None:
                return
            escritor.close()
            escritor = None
            chave = f"{prefixo}{parte_local.name}"
            s3.upload_file(str(parte_local), args.bucket_bronze, chave,
                           ExtraArgs={"Metadata": {
                               "id-carga": str(id_carga),
                               "origem": objeto_raw,
                               "arquivo-origem": arquivo,
                               "sha256-origem": hash_raw,
                           }})
            enviados.append(chave)
            print(f"  -> {chave} ({linhas_na_parte:,} linhas, "
                  f"{parte_local.stat().st_size/1e6:,.1f} MB)")
            parte_local.unlink()
            linhas_na_parte = 0

        z, leitor = abrir_leitor(local, nome_csv, colunas, args.bloco_mb << 20)
        try:
            for lote in leitor:
                n = lote.num_rows
                lote = lote.append_column(
                    "_arquivo_origem", pa.array([objeto_raw] * n, pa.string()))
                lote = lote.append_column(
                    "_dt_carga", pa.array([dt_carga] * n, pa.timestamp("us", tz="UTC")))
                lote = lote.append_column(
                    "_id_carga", pa.array([id_carga] * n, pa.int64()))

                if escritor is None:
                    n_parte += 1
                    parte_local = saida / f"part-{id_carga:05d}-{n_parte:04d}.parquet"
                    escritor = pq.ParquetWriter(parte_local, lote.schema,
                                                compression=COMPRESSAO)

                escritor.write_batch(lote)
                total_linhas += n
                linhas_na_parte += n
                print(f"\r  lidas {total_linhas:,} linhas", end="")

                if linhas_na_parte >= args.linhas_por_arquivo:
                    print()
                    fechar_parte()
            print()
            fechar_parte()
        finally:
            z.close()

        if total_linhas == 0:
            raise ValueError("nenhuma linha lida do CSV")

        destino = f"s3://{args.bucket_bronze}/{prefixo}"
        fechar_carga(con, id_carga, "SUCESSO",
                     objeto_destino=destino, linhas=total_linhas,
                     mensagem=f"{len(enviados)} arquivos parquet")
        print(f"  {tabela}: {total_linhas:,} linhas em "
              f"{len(enviados)} arquivos em {destino}")
        return id_carga

    except (ClientError, BotoCoreError) as exc:
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"\n  FALHOU ao falar com o armazenamento: {exc}", file=sys.stderr)
        print("  o RustFS está no ar? confira com: docker compose ps", file=sys.stderr)
        return None

    except Exception as exc:  # noqa: BLE001
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"\n  FALHOU: {exc}", file=sys.stderr)
        return None

    finally:
        if escritor is not None:
            escritor.close()


def main() -> int:
    p = argparse.ArgumentParser(description="Transformação raw -> bronze.")
    p.add_argument("--edicao", required=True)
    p.add_argument("--bucket-bronze", default="bronze")
    p.add_argument("--db", default="metadados/controle.duckdb")
    p.add_argument("--tmp", default="tmp")
    p.add_argument("--linhas-por-arquivo", type=int, default=1_000_000,
                   help="quantas linhas por arquivo Parquet (default: 1 milhão)")
    p.add_argument("--bloco-mb", type=int, default=64,
                   help="tamanho do lote de leitura do CSV, em MB")
    p.add_argument("--force", action="store_true",
                   help="refaz mesmo se este raw já tiver sido transformado")
    args = p.parse_args()

    con = conectar_controle(Path(args.db))
    try:
        raw = ultima_carga_raw(con, args.edicao)
        if raw is None:
            print(f"nenhuma carga raw bem-sucedida para a edição {args.edicao}.",
                  file=sys.stderr)
            print(f"rode antes: python ingestion/ingest_enem.py --edicao {args.edicao}",
                  file=sys.stderr)
            return 1

        id_raw, objeto_raw, hash_raw, _ = raw
        print(f"origem: carga {id_raw} -> {objeto_raw}")

        try:
            s3 = cliente_s3()
            garantir_bucket(s3, args.bucket_bronze)
            local = garantir_local(s3, objeto_raw, hash_raw, Path(args.tmp))
            csvs = achar_csvs(local, args.edicao)
        except (ClientError, BotoCoreError) as exc:
            print(f"  FALHOU ao falar com o armazenamento: {exc}", file=sys.stderr)
            print("  o RustFS está no ar? confira com: docker compose ps",
                  file=sys.stderr)
            return 1

        pendentes = []
        for nome_csv, tabela in csvs:
            anterior = bronze_ja_feito(con, hash_raw, Path(nome_csv).name)
            if anterior and not args.force:
                print(f"  {tabela}: já virou bronze em {anterior}; nada a fazer")
            else:
                pendentes.append((nome_csv, tabela))

        if not pendentes:
            print("nada a fazer; use --force para refazer")
            return 0

        # layout antigo (um CSV só, sem 'tabela='): sai do caminho antes de gravar
        legado = limpar_prefixo(s3, args.bucket_bronze,
                                f"enem/edicao={args.edicao}/", so_legado=True)

        ok, falhas = [], []
        for nome_csv, tabela in pendentes:
            id_carga = processar_csv(con, s3, args, local, nome_csv, tabela,
                                     objeto_raw, hash_raw)
            (ok if id_carga else falhas).append(id_carga or tabela)

        # se apagamos o layout antigo, a carga antiga deixa de valer mesmo que
        # alguma tabela nova tenha falhado
        n_legado = (marcar_legado_substituido(con, args.edicao, ok)
                    if ok or legado else 0)
        if legado or n_legado:
            print(f"\nlayout antigo: {legado} objetos removidos, "
                  f"{n_legado} cargas marcadas como SUBSTITUIDA")

        print(f"\nbronze: {len(ok)} tabelas geradas (cargas {ok})"
              + (f", {len(falhas)} com ERRO: {falhas}" if falhas else ""))
        return 1 if falhas else 0

    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
