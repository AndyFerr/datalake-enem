# Data lake dos microdados do ENEM

Data lake minimalista construído para o projeto final do Grupo de Estudos de Data
Lakes. Ingere os microdados do ENEM publicados pelo INEP, organiza os dados em
camadas (medallion) e responde perguntas por SQL sobre a camada pronta.

**Estado atual:** camada de ingestão (raw) concluída. Bronze, silver e gold em
desenvolvimento.

---

## Fonte de dados

[Microdados do ENEM — INEP](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enem)

Um pacote `.zip` por edição, contendo o CSV com uma linha por participante e o
dicionário de dados oficial. Começamos pela edição de **2024**; o script aceita
qualquer edição via `--edicao`.

Observações sobre o arquivo, confirmadas na primeira leitura:

- separador: `;`
- encoding: `latin-1` (ISO-8859-1), **não** UTF-8
- o dicionário de dados vem dentro do próprio zip, na pasta `DICIONÁRIO/`

## Perguntas que queremos responder

> TODO — definir com o trio. Elas determinam o grão da tabela gold.

1.
2.
3.

---

## Arquitetura

Seguimos a arquitetura **medallion**, com uma zona a mais antes do bronze:

| Camada | Conteúdo | Formato |
|---|---|---|
| `raw` | o `.zip` exatamente como veio do INEP, nunca alterado | original |
| `bronze` | o CSV convertido, sem tratamento, com colunas de rastreabilidade | Parquet |
| `silver` | tipos corretos, nomes padronizados, sem duplicatas | Parquet |
| `gold` | tabelas desenhadas para responder às perguntas | Parquet |

Separamos `raw` de `bronze` porque o requisito pede que o arquivo original fique
intacto. O `raw` guarda o zip binário; o `bronze` é a primeira representação
tabular, e nele só acrescentamos `_arquivo_origem`, `_dt_carga` e `_id_carga`.

Cada camada é um bucket próprio, o que deixa explícito que elas têm ciclos de
vida e permissões diferentes.

### Ferramentas e por que escolhemos cada uma

**RustFS (armazenamento de objetos, compatível com S3).** Um data lake se apoia
em armazenamento de objetos, não em pastas: espaço de chaves plano, objetos
imutáveis, metadados colados no dado e acesso por HTTP. Escolhemos uma
implementação compatível com a API do S3 para que o mesmo código rode contra
armazenamento local hoje e contra a AWS amanhã, trocando apenas o endpoint.

> Essa decisão se pagou durante o projeto: começamos com MinIO e as imagens
> foram removidas do Docker Hub em setembro de 2026, quando o projeto passou a
> ser distribuído apenas como código-fonte. A migração para o RustFS custou
> trocar o `docker-compose.yml` e três variáveis de ambiente — **nenhuma linha
> do código de ingestão mudou.**

**DuckDB (metadados e consultas).** Banco analítico embarcado, sem servidor, em
um arquivo só. Acumula dois papéis: guarda a tabela de controle das cargas e é o
motor que lê Parquet direto do object storage nas transformações e consultas. Um
componente a menos para subir e manter.

**Parquet (formato das camadas tratadas).** Colunar, comprimido, e carrega o
esquema e estatísticas dentro do próprio arquivo — o que já atende à parte de
"metadados das ferramentas" sem catálogo externo.

**Docker Compose (ambiente).** Garante que os três integrantes rodem o mesmo
armazenamento, na mesma versão, com um comando.

**Python + requests + boto3 (ingestão).** Download em streaming com retomada e
envio ao lake pela API S3.

---

## Como rodar

### Pré-requisitos

- Docker e Docker Compose
- Python 3.11 ou superior

### 1. Subir o armazenamento

```bash
docker compose up -d
docker compose ps        # o serviço 'storage' precisa aparecer como Up
```

Console web em http://localhost:9001 (`rustfsadmin` / `rustfssecret123456`).
A API S3 fica na porta 9000.

### 2. Preparar o ambiente Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Inspecionar o pacote antes de ingerir

```bash
python3 ingestion/ingest_enem.py --edicao 2024 --inspect
```

Baixa o zip e lista o conteúdo sem extrair nem enviar nada. Serve para conferir
o nome do CSV, o separador e o encoding antes de construir o bronze.

### 4. Executar a carga

```bash
python3 ingestion/ingest_enem.py --edicao 2024
```

Rode sempre a partir da raiz do repositório: os caminhos padrão
(`tmp/`, `metadados/`) são relativos ao diretório atual.

O script cria o bucket, envia o arquivo original e registra a carga. Nada
precisa ser criado à mão — nem bucket, nem pasta, nem tabela.

### 5. Conferir o que foi registrado

```bash
python3 -c "import duckdb; duckdb.connect('metadados/controle.duckdb').sql('SELECT id_carga, edicao, camada, status, bytes, dt_inicio FROM controle_cargas ORDER BY id_carga').show()"
```

Rodar o passo 4 duas vezes seguidas deve registrar `DUPLICADA` na segunda: a
ingestão é idempotente, comparando o SHA-256 do arquivo.

---

## Se o download automático falhar

O servidor do INEP é instável e pode derrubar a conexão (`connection reset by
peer`) ou recusar clientes que não pareçam navegador. O script já tenta cinco
vezes, com retomada a partir do ponto onde parou. Se ainda assim não passar,
**baixe manualmente e deixe o arquivo em `tmp/`** — o script detecta e segue a
partir dali, sem perder nada em rastreabilidade.

1. Abra a [página dos microdados do ENEM](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enem)
   no navegador e clique na edição desejada.

2. Mova o arquivo para `tmp/`, **mantendo exatamente o nome original**
   (`microdados_enem_2024.zip`):

   ```bash
   mkdir -p tmp
   cp ~/Downloads/microdados_enem_2024.zip tmp/

   # no WSL, se baixou pelo navegador do Windows:
   cp /mnt/c/Users/<seu-usuario>/Downloads/microdados_enem_2024.zip tmp/
   ```

3. Confira que o arquivo é mesmo um zip (tem que sair `50 4b 03 04`):

   ```bash
   head -c 4 tmp/microdados_enem_2024.zip | od -An -tx1
   ```

4. Rode a carga normalmente:

   ```bash
   python3 ingestion/ingest_enem.py --edicao 2024
   ```

   A saída vai mostrar `arquivo já existe, reaproveitando`. Daí em diante é
   idêntico: o script calcula o SHA-256, registra a carga na tabela de controle
   e envia o arquivo ao bucket `raw` com os metadados de origem.

Alternativa por linha de comando, que às vezes passa onde o script não passa:

```bash
curl -4 -L -C - --retry 10 --retry-all-errors \
  -A "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36" \
  -o tmp/microdados_enem_2024.zip \
  https://download.inep.gov.br/microdados/microdados_enem_2024.zip
```

---

## Metadados

### Registro das cargas

Toda execução grava uma linha em `controle_cargas`, no DuckDB
(`metadados/controle.duckdb`):

| Coluna | Descrição |
|---|---|
| `id_carga` | identificador sequencial da carga |
| `fonte` | origem do dado |
| `edicao` | ano da edição do ENEM |
| `camada` | `raw`, `bronze`, `silver` ou `gold` |
| `url_origem` | endereço exato de onde o arquivo foi baixado |
| `arquivo` | nome do arquivo na fonte |
| `objeto_destino` | caminho do objeto no lake (`s3://...`) |
| `hash_sha256` | impressão digital do arquivo, usada para idempotência |
| `bytes` | tamanho do arquivo |
| `linhas` | número de linhas; `NULL` no raw, preenchido no bronze |
| `dt_inicio` / `dt_fim` | início e fim da carga |
| `status` | `EM_ANDAMENTO`, `SUCESSO`, `ERRO` ou `DUPLICADA` |
| `mensagem` | detalhe do erro ou da duplicidade |

A linha é aberta como `EM_ANDAMENTO` **antes** do trabalho começar e fechada no
fim. Uma carga interrompida deixa a linha aberta, denunciando a falha — se só
gravássemos no sucesso, execuções quebradas seriam invisíveis.

No `raw`, `linhas` fica `NULL` de propósito: contar exigiria descompactar o
arquivo, o que contraria "primeiro guarda como veio".

### Metadados no próprio objeto

Cada objeto enviado leva anexados `fonte`, `edicao`, `url-origem`, `sha256` e
`id-carga`. Assim a procedência viaja junto com o dado, independente da tabela
de controle.

### Dicionário de dados

> TODO — descrever as tabelas da camada gold e o significado de cada coluna.

---

## Estrutura do repositório

```
datalake-enem/
├── docker-compose.yml       # o armazenamento (RustFS)
├── requirements.txt
├── ingestion/
│   └── ingest_enem.py       # download + envio ao raw + registro da carga
├── transformacoes/          # bronze, silver, gold (em desenvolvimento)
├── metadados/
│   └── controle.duckdb      # tabela de controle (não versionado)
├── consultas/               # SQL que responde às perguntas
├── docs/
│   └── diagrama.png         # diagrama do data lake
├── tmp/                     # downloads (não versionado)
└── README.md
```

Não versionamos `tmp/`, `metadados/` nem os dados: o lake inteiro é
reconstruível a partir do código.

## Variáveis de ambiente

Os valores padrão do script já batem com o `docker-compose.yml`. Só exporte se
tiver mudado algo:

```bash
export S3_ENDPOINT=http://localhost:9000
export S3_ACCESS_KEY=rustfsadmin
export S3_SECRET_KEY=rustfssecret123456
```

## O que falta

- [ ] Definir as três perguntas
- [ ] Transformação bronze (CSV → Parquet, com colunas de rastreabilidade)
- [ ] Transformação silver (tipos, nomes, deduplicação)
- [ ] Transformação gold (tabelas que respondem às perguntas)
- [ ] Consultas SQL
- [ ] Diagrama do data lake
- [ ] Dicionário de dados da camada gold
