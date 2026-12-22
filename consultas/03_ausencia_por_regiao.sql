-- Qual é a taxa de ausência em cada dia de prova, por região?
SELECT no_regiao AS regiao,
       dia,
       sum(qt_ausentes) AS ausentes,
       sum(qt_inscritos) AS inscritos,
       round(100.0 * sum(qt_ausentes)
         / sum(qt_inscritos), 1) AS ausencia_pct
FROM ausencia_uf_dia
GROUP BY no_regiao, dia
ORDER BY dia, ausencia_pct DESC;
