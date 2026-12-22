# Dicionário de dados da camada gold

As três tabelas saem de `silver/resultados` e ficam em
`s3://gold/enem/edicao=<ano>/tabela=<tabela>/`, em Parquet.

## Regras usadas em todas

- **Participante válido:** presente nas quatro provas objetivas e com nota de
  redação. Redação zerada conta, porque a nota existe e vale zero.
- **Nota geral:** média simples das cinco notas (Natureza, Humanas, Linguagens,
  Matemática e redação). É uma escolha do trio, o INEP não publica uma nota geral.
- **Região:** primeiro dígito do código IBGE da UF.

## desempenho_uf_rede

Cada linha é um ano, uma UF da escola e uma dependência administrativa. São 97
linhas em 2024. Só entra quem tem escola informada (1.565.797 dos 4.332.944
inscritos).

| Coluna | Tipo | Significado |
|---|---|---|
| `nu_ano` | INTEGER | ano do ENEM |
| `no_regiao` | VARCHAR | região da escola |
| `sg_uf_esc` | VARCHAR | UF da escola |
| `rede` | VARCHAR | `Pública` (federal, estadual e municipal) ou `Privada` |
| `dependencia_adm` | VARCHAR | `Federal`, `Estadual`, `Municipal` ou `Privada` |
| `qt_inscritos` | BIGINT | inscritos do grupo, inclusive quem faltou |

Mais as colunas de nota descritas abaixo.

## ausencia_uf_dia

Cada linha é um ano, uma UF de prova e um dia de prova. São 54 linhas em 2024
(27 UFs e 2 dias). O mesmo inscrito é contado uma vez em cada dia, então não se
deve somar `qt_inscritos` dos dois dias.

| Coluna | Tipo | Significado |
|---|---|---|
| `nu_ano` | INTEGER | ano do ENEM |
| `no_regiao` | VARCHAR | região onde a prova foi aplicada |
| `sg_uf_prova` | VARCHAR | UF onde a prova foi aplicada |
| `dia` | INTEGER | 1: Linguagens, Humanas e redação. 2: Natureza e Matemática |
| `qt_inscritos` | BIGINT | total de inscritos |
| `qt_presentes` | BIGINT | presentes na prova |
| `qt_ausentes` | BIGINT | faltaram à prova |
| `qt_eliminados` | BIGINT | eliminados na prova (não contam como ausentes) |
| `pc_ausencia` | DOUBLE | `100 * qt_ausentes / qt_inscritos` |

## desempenho_municipio

Cada linha é um ano e um município de aplicação da prova. São 1.753 linhas em
2024. É onde a pessoa fez a prova, que pode não ser onde ela mora ou estuda.

| Coluna | Tipo | Significado |
|---|---|---|
| `nu_ano` | INTEGER | ano do ENEM |
| `no_regiao` | VARCHAR | região do município |
| `sg_uf_prova` | VARCHAR | UF do município |
| `co_municipio_prova` | INTEGER | código IBGE do município, 7 dígitos |
| `no_municipio_prova` | VARCHAR | nome do município |
| `qt_inscritos` | BIGINT | inscritos do município, inclusive quem faltou |

Mais as colunas de nota descritas abaixo.

## Colunas de nota (desempenho_uf_rede e desempenho_municipio)

| Coluna | Tipo | Significado |
|---|---|---|
| `qt_validos` | BIGINT | participantes válidos |
| `soma_nota_geral` | DOUBLE | soma da nota geral dos válidos, para reagrupar sem tirar média de médias |
| `media_geral` | DOUBLE | média da nota geral |
| `media_cn` | DOUBLE | média de Ciências da Natureza |
| `media_ch` | DOUBLE | média de Ciências Humanas |
| `media_lc` | DOUBLE | média de Linguagens e Códigos |
| `media_mt` | DOUBLE | média de Matemática |
| `media_redacao` | DOUBLE | média da redação |

As médias consideram só os válidos e ficam nulas se o grupo não tiver nenhum.

## Rastreabilidade (todas as tabelas)

| Coluna | Tipo | Significado |
|---|---|---|
| `_id_carga_silver` | BIGINT | carga silver que deu origem à linha |
| `_id_carga` | BIGINT | carga gold que gravou a linha |
| `_dt_carga` | TIMESTAMPTZ | data e hora da carga gold |
