#!/usr/bin/env python3
"""
Ingestão dos microdados do ENEM (INEP) na camada raw do data lake.

Armazenamento: RustFS (compatível com S3), subido pelo docker-compose.yml.

Fluxo:
  1. baixa o .zip da edição pedida (em streaming, calculando o SHA-256 no caminho)
  2. envia o arquivo ORIGINAL, sem nenhuma alteração, para o object storage
  3. registra a carga na tabela de controle (DuckDB)

Idempotência: se o mesmo arquivo (mesmo hash) já tiver sido carregado com
sucesso, a carga é marcada como DUPLICADA e nada é reenviado (use --force
para forçar).

Uso:
    python ingest_enem.py --edicao 2024
    python ingest_enem.py --edicao 2024 --inspect       # só lista o conteúdo do zip
    python ingest_enem.py --edicao 2024 --force

Variáveis de ambiente (os defaults batem com o docker-compose.yml):
    S3_ENDPOINT    (http://localhost:9000)
    S3_ACCESS_KEY  (rustfsadmin)
    S3_SECRET_KEY  (rustfssecret123456)
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import duckdb
import requests
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

FONTE = "INEP - Microdados do ENEM"
URL_TEMPLATE = "https://download.inep.gov.br/microdados/microdados_enem_{edicao}.zip"
CHUNK = 8 * 1024 * 1024  # 8 MiB
TENTATIVAS = 5
# o servidor do INEP derruba conexao de cliente que nao parece navegador
USER_AGENT = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36")

DDL = """
CREATE SEQUENCE IF NOT EXISTS seq_carga START 1;

CREATE TABLE IF NOT EXISTS controle_cargas (
    id_carga        BIGINT PRIMARY KEY DEFAULT nextval('seq_carga'),
    fonte           VARCHAR   NOT NULL,  -- de onde veio o dado
    edicao          VARCHAR,             -- recorte da fonte (ano do exame)
    camada          VARCHAR   NOT NULL,  -- raw | bronze | silver | gold
    url_origem      VARCHAR,             -- endereço exato de onde foi baixado
    arquivo         VARCHAR   NOT NULL,  -- nome do arquivo na fonte
    objeto_destino  VARCHAR,             -- caminho no lake (s3://...)
    hash_sha256     VARCHAR,             -- impressão digital do arquivo
    bytes           BIGINT,
    linhas          BIGINT,              -- NULL no raw: o arquivo é um zip binário
    dt_inicio       TIMESTAMP NOT NULL,
    dt_fim          TIMESTAMP,
    status          VARCHAR   NOT NULL,  -- EM_ANDAMENTO | SUCESSO | ERRO | DUPLICADA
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


def abrir_carga(con, edicao: str, url: str, arquivo: str) -> int:
    row = con.execute(
        """
        INSERT INTO controle_cargas
            (fonte, edicao, camada, url_origem, arquivo, dt_inicio, status)
        VALUES (?, ?, 'raw', ?, ?, ?, 'EM_ANDAMENTO')
        RETURNING id_carga
        """,
        [FONTE, edicao, url, arquivo, datetime.now(timezone.utc)],
    ).fetchone()
    return row[0]


def fechar_carga(con, id_carga: int, status: str, **campos) -> None:
    campos["status"] = status
    campos["dt_fim"] = datetime.now(timezone.utc)
    sets = ", ".join(f"{k} = ?" for k in campos)
    con.execute(
        f"UPDATE controle_cargas SET {sets} WHERE id_carga = ?",
        [*campos.values(), id_carga],
    )


def hash_ja_carregado(con, hash_sha256: str, id_atual: int) -> str | None:
    row = con.execute(
        """
        SELECT objeto_destino
        FROM controle_cargas
        WHERE hash_sha256 = ? AND status = 'SUCESSO' AND id_carga <> ?
        LIMIT 1
        """,
        [hash_sha256, id_atual],
    ).fetchone()
    return row[0] if row else None


# --------------------------------------------------------------------------
# download
# --------------------------------------------------------------------------
def sha256_do_arquivo(caminho: Path) -> str:
    sha = hashlib.sha256()
    with open(caminho, "rb") as fh:
        for bloco in iter(lambda: fh.read(CHUNK), b""):
            sha.update(bloco)
    return sha.hexdigest()


def baixar(url: str, destino: Path, tentativas: int = TENTATIVAS) -> int:
    """
    Baixa com retentativa e retomada: se a conexão cair, continua de onde parou
    usando o cabeçalho Range. Devolve o tamanho final em bytes.
    """
    destino.parent.mkdir(parents=True, exist_ok=True)
    parcial = destino.with_suffix(destino.suffix + ".parcial")

    for tentativa in range(1, tentativas + 1):
        ja_tenho = parcial.stat().st_size if parcial.exists() else 0
        cabecalhos = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
        if ja_tenho:
            cabecalhos["Range"] = f"bytes={ja_tenho}-"
            print(f"  retomando a partir de {ja_tenho/1e6:,.1f} MB")

        try:
            with requests.get(url, stream=True, timeout=(30, 300),
                              headers=cabecalhos) as resp:
                resp.raise_for_status()

                if ja_tenho and resp.status_code == 206:
                    modo, baixado = "ab", ja_tenho      # servidor aceitou retomar
                else:
                    modo, baixado = "wb", 0             # recomeca do zero
                    if ja_tenho:
                        print("  servidor ignorou o Range, recomecando")

                esperado = baixado + int(resp.headers.get("Content-Length", 0))

                with open(parcial, modo) as fh:
                    for bloco in resp.iter_content(chunk_size=CHUNK):
                        fh.write(bloco)
                        baixado += len(bloco)
                        if esperado:
                            print(f"\r  baixando: {baixado/1e6:,.0f} MB "
                                  f"({100*baixado/esperado:.1f}%)", end="")
                print()

            if esperado and parcial.stat().st_size != esperado:
                raise IOError(f"recebi {parcial.stat().st_size} de {esperado} bytes")

            parcial.replace(destino)      # so vira definitivo quando esta inteiro
            return destino.stat().st_size

        except (requests.RequestException, IOError) as exc:
            if tentativa == tentativas:
                raise
            espera = 2 ** tentativa
            print(f"\n  tentativa {tentativa}/{tentativas} falhou ({exc})")
            print(f"  nova tentativa em {espera}s")
            time.sleep(espera)

    raise RuntimeError("inalcancavel")


# --------------------------------------------------------------------------
# object storage (RustFS / qualquer servidor compatível com S3)
# --------------------------------------------------------------------------
def cliente_s3():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "rustfsadmin"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "rustfssecret123456"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        config=Config(
            # servidores locais usam http://host:porta/bucket/chave,
            # e não o estilo bucket.host da AWS
            s3={"addressing_style": "path"},
            # os SDKs novos da AWS mandam checksums extras que nem todo
            # servidor compatível com S3 aceita; só quando for obrigatório
            request_checksum_calculation="when_required",
            response_checksum_validation="when_supported",
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def garantir_bucket(s3, bucket: str) -> None:
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=bucket)
        print(f"  bucket '{bucket}' criado")


def enviar(s3, origem: Path, bucket: str, chave: str, metadados: dict) -> str:
    s3.upload_file(
        Filename=str(origem),
        Bucket=bucket,
        Key=chave,
        ExtraArgs={"Metadata": metadados},
    )
    return f"s3://{bucket}/{chave}"


def listar_zip(caminho: Path) -> None:
    """Mostra o conteúdo do zip sem extrair nada."""
    with zipfile.ZipFile(caminho) as z:
        itens = [i for i in z.infolist() if not i.is_dir()]
        print(f"  {len(itens)} arquivos no zip:")
        for info in sorted(itens, key=lambda i: -i.file_size):
            print(f"    {info.file_size/1e6:>10,.1f} MB  {info.filename}")


# --------------------------------------------------------------------------
def main() -> int:
    p = argparse.ArgumentParser(description="Ingestão dos microdados do ENEM.")
    p.add_argument("--edicao", required=True, help="ano da edição, ex.: 2024")
    p.add_argument("--bucket", default="raw", help="bucket de destino (default: raw)")
    p.add_argument("--db", default="metadados/controle.duckdb",
                   help="arquivo DuckDB da tabela de controle")
    p.add_argument("--tmp", default="tmp", help="diretório para o download")
    p.add_argument("--force", action="store_true",
                   help="reenvia mesmo se o hash já tiver sido carregado")
    p.add_argument("--inspect", action="store_true",
                   help="apenas baixa e lista o conteúdo do zip, sem enviar ao lake")
    args = p.parse_args()

    url = URL_TEMPLATE.format(edicao=args.edicao)
    arquivo = url.rsplit("/", 1)[-1]
    local = Path(args.tmp) / arquivo
    dt_carga = datetime.now(timezone.utc).date().isoformat()
    chave = f"enem/edicao={args.edicao}/dt_carga={dt_carga}/{arquivo}"

    con = conectar_controle(Path(args.db))
    id_carga = abrir_carga(con, args.edicao, url, arquivo)
    print(f"[carga {id_carga}] {url}")

    try:
        if local.exists():
            print(f"  arquivo já existe em {local}, reaproveitando")
            total = local.stat().st_size
            hash_sha256 = sha256_do_arquivo(local)
        else:
            total = baixar(url, local)
            hash_sha256 = sha256_do_arquivo(local)

        print(f"  {total/1e6:,.1f} MB  sha256={hash_sha256[:16]}...")

        if args.inspect:
            listar_zip(local)
            fechar_carga(con, id_carga, "DUPLICADA", bytes=total,
                         hash_sha256=hash_sha256, mensagem="execução --inspect")
            return 0

        anterior = hash_ja_carregado(con, hash_sha256, id_carga)
        if anterior and not args.force:
            print(f"  arquivo idêntico já está no lake em {anterior}; nada a fazer")
            fechar_carga(con, id_carga, "DUPLICADA", bytes=total,
                         hash_sha256=hash_sha256,
                         mensagem=f"mesmo hash de {anterior}")
            return 0

        s3 = cliente_s3()
        garantir_bucket(s3, args.bucket)
        destino = enviar(s3, local, args.bucket, chave, {
            "fonte": FONTE,
            "edicao": args.edicao,
            "url-origem": url,
            "sha256": hash_sha256,
            "id-carga": str(id_carga),
        })
        print(f"  enviado para {destino}")

        fechar_carga(con, id_carga, "SUCESSO", bytes=total,
                     hash_sha256=hash_sha256, objeto_destino=destino)
        return 0

    except (ClientError, BotoCoreError) as exc:
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"  FALHOU ao falar com o armazenamento: {exc}", file=sys.stderr)
        print("  o RustFS está no ar? confira com: docker compose ps", file=sys.stderr)
        return 1

    except Exception as exc:  # noqa: BLE001 - queremos registrar qualquer falha
        fechar_carga(con, id_carga, "ERRO", mensagem=f"{type(exc).__name__}: {exc}")
        print(f"  FALHOU: {exc}", file=sys.stderr)
        return 1

    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())