"""
Esquema da camada silver dos microdados do ENEM.

Para cada tabela do bronze (uma por CSV da pasta DADOS/ do zip), lista cada
coluna original, o nome novo e o tipo na silver. Montado a partir do cabeçalho
dos CSVs de 2024 e do dicionário oficial
(DICIONÁRIO/Dicionário_Microdados_Enem_2024.xlsx, abas PARTICIPANTES_2024,
RESULTADOS_2024 e ITENS_PROVA_2024).

Regras:
  - nomes: snake_case minúsculo, mantendo os prefixos do INEP
    (NU_NOTA_MT -> nu_nota_mt, CO_MUNICIPIO_PROVA -> co_municipio_prova)
  - tipos:
      nu_nota_* e nu_param_*  DOUBLE   (notas e parâmetros da TRI)
      co_municipio_*          INTEGER  (código IBGE de 7 dígitos)
      tp_*                    SMALLINT (categorias numéricas do dicionário),
                                       exceto tp_sexo, que é M/F -> VARCHAR
      in_*                    BOOLEAN  (0/1)
      demais                  VARCHAR  (códigos, siglas, nomes, vetores de
                                       respostas e questionário Q001..Q023)

Chaves (confirmadas no dicionário e nos dados):
  - participantes: nu_inscricao (máscara única por inscrito em 2024)
  - resultados:    nu_sequencial (identifica cada linha de resultados; nota 1
                   do dicionário: não liga com nu_inscricao)
  - itens_prova:   (co_prova, co_item) — (co_prova, co_posicao) se repete nas
                   5 primeiras questões de Linguagens, que têm versão em inglês
                   e em espanhol (tp_lingua)

Partição: sg_uf_prova nas tabelas que têm a coluna; itens_prova não tem UF e
fica sem partição.
"""

from __future__ import annotations

# (coluna original no bronze, nome na silver, tipo na silver)
Coluna = tuple[str, str, str]

PARTICIPANTES: list[Coluna] = [
    ("NU_INSCRICAO", "nu_inscricao", "VARCHAR"),
    ("NU_ANO", "nu_ano", "VARCHAR"),
    ("TP_FAIXA_ETARIA", "tp_faixa_etaria", "SMALLINT"),
    ("TP_SEXO", "tp_sexo", "VARCHAR"),
    ("TP_ESTADO_CIVIL", "tp_estado_civil", "SMALLINT"),
    ("TP_COR_RACA", "tp_cor_raca", "SMALLINT"),
    ("TP_NACIONALIDADE", "tp_nacionalidade", "SMALLINT"),
    ("TP_ST_CONCLUSAO", "tp_st_conclusao", "SMALLINT"),
    ("TP_ANO_CONCLUIU", "tp_ano_concluiu", "SMALLINT"),
    ("TP_ENSINO", "tp_ensino", "SMALLINT"),
    ("IN_TREINEIRO", "in_treineiro", "BOOLEAN"),
    ("CO_MUNICIPIO_PROVA", "co_municipio_prova", "INTEGER"),
    ("NO_MUNICIPIO_PROVA", "no_municipio_prova", "VARCHAR"),
    ("CO_UF_PROVA", "co_uf_prova", "VARCHAR"),
    ("SG_UF_PROVA", "sg_uf_prova", "VARCHAR"),
    ("Q001", "q001", "VARCHAR"),
    ("Q002", "q002", "VARCHAR"),
    ("Q003", "q003", "VARCHAR"),
    ("Q004", "q004", "VARCHAR"),
    ("Q005", "q005", "VARCHAR"),
    ("Q006", "q006", "VARCHAR"),
    ("Q007", "q007", "VARCHAR"),
    ("Q008", "q008", "VARCHAR"),
    ("Q009", "q009", "VARCHAR"),
    ("Q010", "q010", "VARCHAR"),
    ("Q011", "q011", "VARCHAR"),
    ("Q012", "q012", "VARCHAR"),
    ("Q013", "q013", "VARCHAR"),
    ("Q014", "q014", "VARCHAR"),
    ("Q015", "q015", "VARCHAR"),
    ("Q016", "q016", "VARCHAR"),
    ("Q017", "q017", "VARCHAR"),
    ("Q018", "q018", "VARCHAR"),
    ("Q019", "q019", "VARCHAR"),
    ("Q020", "q020", "VARCHAR"),
    ("Q021", "q021", "VARCHAR"),
    ("Q022", "q022", "VARCHAR"),
    ("Q023", "q023", "VARCHAR"),
]

RESULTADOS: list[Coluna] = [
    ("NU_SEQUENCIAL", "nu_sequencial", "VARCHAR"),
    ("NU_ANO", "nu_ano", "VARCHAR"),
    ("CO_ESCOLA", "co_escola", "VARCHAR"),
    ("CO_MUNICIPIO_ESC", "co_municipio_esc", "INTEGER"),
    ("NO_MUNICIPIO_ESC", "no_municipio_esc", "VARCHAR"),
    ("CO_UF_ESC", "co_uf_esc", "VARCHAR"),
    ("SG_UF_ESC", "sg_uf_esc", "VARCHAR"),
    ("TP_DEPENDENCIA_ADM_ESC", "tp_dependencia_adm_esc", "SMALLINT"),
    ("TP_LOCALIZACAO_ESC", "tp_localizacao_esc", "SMALLINT"),
    ("TP_SIT_FUNC_ESC", "tp_sit_func_esc", "SMALLINT"),
    ("CO_MUNICIPIO_PROVA", "co_municipio_prova", "INTEGER"),
    ("NO_MUNICIPIO_PROVA", "no_municipio_prova", "VARCHAR"),
    ("CO_UF_PROVA", "co_uf_prova", "VARCHAR"),
    ("SG_UF_PROVA", "sg_uf_prova", "VARCHAR"),
    ("TP_PRESENCA_CN", "tp_presenca_cn", "SMALLINT"),
    ("TP_PRESENCA_CH", "tp_presenca_ch", "SMALLINT"),
    ("TP_PRESENCA_LC", "tp_presenca_lc", "SMALLINT"),
    ("TP_PRESENCA_MT", "tp_presenca_mt", "SMALLINT"),
    ("CO_PROVA_CN", "co_prova_cn", "VARCHAR"),
    ("CO_PROVA_CH", "co_prova_ch", "VARCHAR"),
    ("CO_PROVA_LC", "co_prova_lc", "VARCHAR"),
    ("CO_PROVA_MT", "co_prova_mt", "VARCHAR"),
    ("NU_NOTA_CN", "nu_nota_cn", "DOUBLE"),
    ("NU_NOTA_CH", "nu_nota_ch", "DOUBLE"),
    ("NU_NOTA_LC", "nu_nota_lc", "DOUBLE"),
    ("NU_NOTA_MT", "nu_nota_mt", "DOUBLE"),
    ("TX_RESPOSTAS_CN", "tx_respostas_cn", "VARCHAR"),
    ("TX_RESPOSTAS_CH", "tx_respostas_ch", "VARCHAR"),
    ("TX_RESPOSTAS_LC", "tx_respostas_lc", "VARCHAR"),
    ("TX_RESPOSTAS_MT", "tx_respostas_mt", "VARCHAR"),
    ("TP_LINGUA", "tp_lingua", "SMALLINT"),
    ("TX_GABARITO_CN", "tx_gabarito_cn", "VARCHAR"),
    ("TX_GABARITO_CH", "tx_gabarito_ch", "VARCHAR"),
    ("TX_GABARITO_LC", "tx_gabarito_lc", "VARCHAR"),
    ("TX_GABARITO_MT", "tx_gabarito_mt", "VARCHAR"),
    ("TP_STATUS_REDACAO", "tp_status_redacao", "SMALLINT"),
    ("NU_NOTA_COMP1", "nu_nota_comp1", "DOUBLE"),
    ("NU_NOTA_COMP2", "nu_nota_comp2", "DOUBLE"),
    ("NU_NOTA_COMP3", "nu_nota_comp3", "DOUBLE"),
    ("NU_NOTA_COMP4", "nu_nota_comp4", "DOUBLE"),
    ("NU_NOTA_COMP5", "nu_nota_comp5", "DOUBLE"),
    ("NU_NOTA_REDACAO", "nu_nota_redacao", "DOUBLE"),
]

ITENS_PROVA: list[Coluna] = [
    ("CO_POSICAO", "co_posicao", "VARCHAR"),
    ("SG_AREA", "sg_area", "VARCHAR"),
    ("CO_ITEM", "co_item", "VARCHAR"),
    ("TX_GABARITO", "tx_gabarito", "VARCHAR"),
    ("CO_HABILIDADE", "co_habilidade", "VARCHAR"),
    ("IN_ITEM_ABAN", "in_item_aban", "BOOLEAN"),
    ("TX_MOTIVO_ABAN", "tx_motivo_aban", "VARCHAR"),
    ("NU_PARAM_A", "nu_param_a", "DOUBLE"),
    ("NU_PARAM_B", "nu_param_b", "DOUBLE"),
    ("NU_PARAM_C", "nu_param_c", "DOUBLE"),
    ("TX_COR", "tx_cor", "VARCHAR"),
    ("CO_PROVA", "co_prova", "VARCHAR"),
    ("TP_LINGUA", "tp_lingua", "SMALLINT"),
    ("IN_ITEM_ADAPTADO", "in_item_adaptado", "BOOLEAN"),
]

TABELAS: dict[str, dict] = {
    "participantes": {
        "colunas": PARTICIPANTES,
        "chave": ["nu_inscricao"],
        "particao": "sg_uf_prova",
    },
    "resultados": {
        "colunas": RESULTADOS,
        "chave": ["nu_sequencial"],
        "particao": "sg_uf_prova",
    },
    "itens_prova": {
        "colunas": ITENS_PROVA,
        "chave": ["co_prova", "co_item"],
        "particao": None,
    },
}
