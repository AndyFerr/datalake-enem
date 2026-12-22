-- Qual é a taxa de ausência em cada dia de prova, por UF?
SELECT d1.sg_uf_prova AS uf,
       d1.qt_inscritos AS inscritos,
       round(d1.pc_ausencia, 1) AS dia1_pct,
       round(d2.pc_ausencia, 1) AS dia2_pct
FROM ausencia_uf_dia d1
JOIN ausencia_uf_dia d2 ON d2.sg_uf_prova = d1.sg_uf_prova AND d2.dia = 2
WHERE d1.dia = 1
ORDER BY d2.pc_ausencia DESC;
