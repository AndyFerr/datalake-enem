# Data lake dos microdados do ENEM

Data lake minimalista construído para o projeto final do Grupo de Estudos de Data
Lakes. Ingere os microdados do ENEM publicados pelo INEP, organiza os dados em
camadas (medallion) e responde perguntas por SQL sobre a camada pronta.

**Estado atual:** raw, bronze, silver e gold concluídos, com as perguntas respondidas.

---

## Fonte de dados

[Microdados do ENEM — INEP](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enem)

Um pacote `.zip` por edição, contendo os CSVs de microdados e o dicionário de
dados oficial. Começamos pela edição de **2024**; o script aceita
qualquer edição via `--edicao`.

Observações sobre o arquivo, confirmadas na primeira leitura:

- separador: `;`
- encoding: `latin-1` (ISO-8859-1), **não** UTF-8
- o dicionário de dados vem dentro do próprio zip, na pasta `DICIONÁRIO/`
- em 2024 os dados vêm em três CSVs na pasta `DADOS/`: `PARTICIPANTES_2024.csv`
  (perfil e questionário), `RESULTADOS_2024.csv` (notas) e
  `ITENS_PROVA_2024.csv` (itens de cada prova)

## Perguntas que queremos responder

1. Qual é a diferença de nota média entre alunos de escola pública e privada em
   cada UF?
2. Qual é a taxa de ausência em cada dia de prova, por UF e por região?
3. Quais são os 10 municípios com a maior nota média, considerando só os
   participantes válidos?

### Respostas (ENEM 2024)

1. A escola privada tem média maior em todas as UFs. No país são 614,1 pontos na
   privada e 510,8 na pública, diferença de 103,3. A maior diferença é no
   Tocantins (126,7) e a menor em Rondônia (78,4).
2. Faltaram 26,8% no primeiro dia e 30,6% no segundo. O segundo dia tem mais
   ausência em todas as UFs. O Rio Grande do Sul tem a maior taxa (43,7% e 48,7%)
   e o Ceará a menor (21,5% e 24,3%).
3. Veranópolis (RS) com 598,7, Valinhos (SP) com 597,4 e Itaúna (MG) com 595,5
   são os três primeiros. A lista completa sai na consulta 04.

### Cuidados ao ler as respostas

- **Válido** é quem fez as quatro provas objetivas e tem nota de redação: 2.990.093
  dos 4.332.944 inscritos. Redação zerada entra como zero.
- **Nota geral** é a média simples das cinco notas, uma escolha nossa.
- Na pergunta 1 só entra quem tem escola informada, 1.565.797 inscritos. São
  prováveis concluintes do ensino médio em 2024. Quem já se formou fica de fora.
- Na pergunta 3 o município é o de aplicação da prova, que pode não ser onde a
  pessoa mora. Exigimos pelo menos 100 válidos, o que tira 22 dos 1.753 municípios.
  Com um corte de 500, Veranópolis e Arroio do Meio saem da lista.
- São diferenças de média. Os dados não dizem a causa delas.

---

## Arquitetura

Seguimos a arquitetura **medallion**, com uma zona a mais antes do bronze:

| Camada | Conteúdo | Formato |
|---|---|---|
| `raw` | o `.zip` exatamente como veio do INEP, nunca alterado | original |
| `bronze` | cada CSV convertido, sem tratamento, com colunas de rastreabilidade | Parquet |
| `silver` | tipos corretos, nomes padronizados, sem duplicatas | Parquet |
| `gold` | tabelas desenhadas para responder às perguntas | Parquet |

Separamos `raw` de `bronze` porque o requisito pede que o arquivo original fique
intacto. O `raw` guarda o zip binário; o `bronze` é a primeira representação
tabular, e nele só acrescentamos `_arquivo_origem`, `_dt_carga` e `_id_carga`.

Cada camada é um bucket próprio, o que deixa explícito que elas têm ciclos de
vida e permissões diferentes.

![Diagrama do data lake](docs/diagrama.png)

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

- Docker e Docker Compose (no Windows, o Docker Desktop já traz os dois)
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
source .venv/bin/activate        # Linux, macOS e WSL
pip install -r requirements.txt
```

No Windows, ative com `.venv\Scripts\Activate.ps1` (PowerShell) ou
`source .venv/Scripts/activate` (Git Bash).

### 3. Inspecionar o pacote antes de ingerir

```bash
python3 ingestion/ingest_enem.py --edicao 2024 --inspect
```

Baixa o zip e lista o conteúdo sem extrair nem enviar nada. Serve para conferir
o nome dos CSVs, o separador e o encoding antes de construir o bronze.

### 4. Executar a carga

```bash
python3 ingestion/ingest_enem.py --edicao 2024
```

Rode sempre a partir da raiz do repositório: os caminhos padrão
(`tmp/`, `metadados/`) são relativos ao diretório atual.

O script cria o bucket, envia o arquivo original e registra a carga. Nada
precisa ser criado à mão — nem bucket, nem pasta, nem tabela.

### 5. Gerar o bronze

```bash
python3 transformations/bronze.py --edicao 2024
```

Lê o zip da última carga raw bem-sucedida da edição, converte cada CSV da
pasta `DADOS/` para Parquet (tudo como texto, sem tratamento) e grava no bucket
`bronze`, uma partição por arquivo: `enem/edicao=2024/tabela=participantes/`,
`tabela=resultados/` e `tabela=itens_prova/`. Cada CSV vira uma linha na tabela
de controle, com a contagem de linhas. Se aquele CSV daquele zip (pelo hash) já
virou bronze, o script responde "nada a fazer". Use `--force` para refazer: a
partição anterior é apagada e as cargas bronze antigas ficam marcadas como
`SUBSTITUIDA`.

A partir de 2024 o INEP publica participantes (perfil e questionário) e
resultados (notas) em arquivos separados, sem chave em comum (LGPD): só dá para
cruzar os dois agregando, por exemplo por município de prova.

### 6. Gerar a silver

```bash
python3 transformations/silver.py --edicao 2024
```

Lê o bronze direto do RustFS com o DuckDB e grava no bucket `silver`
(`enem/edicao=2024/tabela=<tabela>/`), aplicando o esquema de
`transformations/silver_schema.py`: nomes em snake_case minúsculo (mantendo os
prefixos do INEP, como `nu_nota_mt`), notas `DOUBLE`, códigos de município
`INTEGER`, `tp_*` `SMALLINT`, `in_*` `BOOLEAN` e o resto texto. String vazia
vira `NULL`; valores que não convertem são contados e vão para a `mensagem` da
carga. Duplicatas pela chave de cada tabela são removidas e contadas.
Participantes e resultados ficam particionados por `sg_uf_prova`.

Como o bronze, é idempotente (se aquela carga bronze já virou silver, responde
"nada a fazer") e aceita `--force`. `--tabela resultados` processa só uma
tabela.

Para consultar a silver no DuckDB, configure o acesso ao RustFS e leia com
`hive_partitioning = true` (é o que traz a coluna `sg_uf_prova` de volta):

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET lake (TYPE s3, KEY_ID 'rustfsadmin', SECRET 'rustfssecret123456',
                    ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false);

SELECT sg_uf_prova, round(avg(nu_nota_mt), 1) AS media_mt
FROM read_parquet('s3://silver/enem/edicao=2024/tabela=resultados/**/*.parquet',
                  hive_partitioning = true)
GROUP BY 1
ORDER BY 2 DESC;
```

### 7. Gerar a gold

```bash
python3 transformations/gold.py --edicao 2024
```

Lê `silver/resultados` e grava três tabelas no bucket `gold`:
`desempenho_uf_rede`, `ausencia_uf_dia` e `desempenho_municipio`. Antes de gravar,
confere se o grão não se repete e se o total de inscritos bate com a silver. Se não
bater, a carga fica como `ERRO` e a tabela anterior não é apagada. Também responde
"nada a fazer" quando não há silver nova e aceita `--force`.

### 8. Responder às perguntas

```bash
python3 consultas/executar.py        # todas
python3 consultas/executar.py 04     # só a consulta 04
```

| Arquivo | Pergunta |
|---|---|
| `01_publica_x_privada.sql` | 1 |
| `02_ausencia_por_uf.sql` | 2, por UF |
| `03_ausencia_por_regiao.sql` | 2, por região |
| `04_top10_municipios.sql` | 3 |

### 9. Conferir o que foi registrado

```bash
python3 -c "import duckdb; duckdb.connect('metadados/controle.duckdb').sql('SELECT id_carga, edicao, camada, arquivo, status, linhas, dt_inicio FROM controle_cargas ORDER BY id_carga').show()"
```

Rodar o passo 4 duas vezes seguidas deve registrar `DUPLICADA` na segunda: a
ingestão é idempotente, comparando o SHA-256 do arquivo. Rodar de novo os passos
5, 6 e 7 sem `--force` responde "nada a fazer" e não grava nada.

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
(`metadados/controle.duckdb`).

O `controle.duckdb` **não é versionado**: é estado de execução, binário, e
muda a cada carga. Cada integrante gera o seu ao rodar o lake, e o git não
conseguiria juntar versões diferentes. Para a apresentação, guardamos um
retrato exportado em `docs/controle_cargas.csv` (todas as colunas, ordenado
por `id_carga`). Para regenerá-lo depois de novas cargas:

```bash
python3 -c "import duckdb; duckdb.connect('metadados/controle.duckdb', read_only=True).execute(\"COPY (SELECT * FROM controle_cargas ORDER BY id_carga) TO 'docs/controle_cargas.csv' (HEADER, DELIMITER ',')\")"
```

Colunas da tabela:

| Coluna | Descrição |
|---|---|
| `id_carga` | identificador sequencial da carga |
| `fonte` | origem do dado |
| `edicao` | ano da edição do ENEM |
| `camada` | `raw`, `bronze`, `silver` ou `gold` |
| `url_origem` | de onde veio o dado: a URL do INEP no raw, o objeto da camada anterior nas outras |
| `arquivo` | nome do arquivo na fonte (o zip no raw, o CSV no bronze e na silver); na gold, o nome da tabela |
| `objeto_destino` | caminho do objeto no lake (`s3://...`) |
| `hash_sha256` | impressão digital do zip de origem, usada para idempotência |
| `bytes` | tamanho do arquivo |
| `linhas` | número de linhas; `NULL` no raw, preenchido nas outras camadas |
| `dt_inicio` / `dt_fim` | início e fim da carga |
| `status` | `EM_ANDAMENTO`, `SUCESSO`, `ERRO`, `DUPLICADA` ou `SUBSTITUIDA` |
| `mensagem` | detalhe do erro ou da duplicidade; na silver, a carga bronze de origem, as duplicatas removidas e as falhas de conversão; na gold, a carga silver de origem |

A linha é aberta como `EM_ANDAMENTO` **antes** do trabalho começar e fechada no
fim. Uma carga interrompida deixa a linha aberta, denunciando a falha — se só
gravássemos no sucesso, execuções quebradas seriam invisíveis.

No `raw`, `linhas` fica `NULL` de propósito: contar exigiria descompactar o
arquivo, o que contraria "primeiro guarda como veio".

`SUBSTITUIDA` aparece nas camadas derivadas (bronze, silver e gold): quando uma carga
é refeita com `--force`, os arquivos da carga anterior são apagados e a linha
antiga passa de `SUCESSO` para `SUBSTITUIDA`, com o número da carga nova na
`mensagem`. Assim a tabela nunca aponta como válido um objeto que não existe
mais.

### Metadados no próprio objeto

Cada objeto do raw leva anexados `fonte`, `edicao`, `url-origem`, `sha256` e
`id-carga`; cada Parquet do bronze leva `id-carga`, `origem`, `arquivo-origem` e
`sha256-origem`. Assim a procedência viaja junto com o dado, independente da
tabela de controle. Na silver, a procedência fica nas próprias linhas
(`_id_carga_bronze`, `_id_carga`, `_dt_carga`), e na gold também
(`_id_carga_silver`, `_id_carga`, `_dt_carga`).

### Dicionário de dados

As tabelas da gold, o que cada linha representa e o significado de cada coluna
estão em [docs/dicionario_gold.md](docs/dicionario_gold.md). Os nomes e tipos da
silver estão em `transformations/silver_schema.py`.

---

## Estrutura do repositório

```
datalake-enem/
├── docker-compose.yml       # o armazenamento (RustFS)
├── requirements.txt
├── ingestion/
│   └── ingest_enem.py       # download + envio ao raw + registro da carga
├── transformations/
│   ├── bronze.py            # raw -> bronze (CSV -> Parquet) + registro da carga
│   ├── silver.py            # bronze -> silver (tipos, nomes, deduplicação)
│   ├── silver_schema.py     # mapeamento coluna original -> nome -> tipo
│   └── gold.py              # silver -> gold (uma tabela por pergunta)
├── metadados/
│   └── controle.duckdb      # tabela de controle (não versionado)
├── consultas/
│   ├── *.sql                # SQL que responde às perguntas
│   └── executar.py          # roda as consultas e mostra as respostas
├── docs/
│   ├── controle_cargas.csv  # retrato exportado da tabela de controle
│   ├── diagrama.png         # diagrama do data lake (fonte em diagrama.svg)
│   └── dicionario_gold.md   # descrição das tabelas da gold
├── tmp/                     # downloads (não versionado)
└── readme.md
```

Não versionamos `tmp/`, `metadados/` nem os dados: o lake inteiro é
reconstruível a partir do código. A única exceção ao `*.csv` do `.gitignore` é
`docs/controle_cargas.csv`.

## Variáveis de ambiente

Os valores padrão dos scripts já batem com o
`docker-compose.yml`. Só exporte se tiver mudado algo:

```bash
export S3_ENDPOINT=http://localhost:9000
export S3_ACCESS_KEY=rustfsadmin
export S3_SECRET_KEY=rustfssecret123456
export S3_REGION=us-east-1
```

No PowerShell: `$env:S3_ENDPOINT = "http://localhost:9000"` (e assim por diante).

## Participantes

- Andrey Ferreira
- Gabriel Calixto
- Marco Albuquerque
