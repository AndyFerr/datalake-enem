-- Quais são os 10 municípios com a maior nota média?
-- Só entram municípios com pelo menos 100 participantes válidos
SELECT no_municipio_prova AS municipio,
       sg_uf_prova AS uf,
       qt_validos AS validos,
       round(media_geral, 1) AS media
FROM desempenho_municipio
WHERE qt_validos >= 100
ORDER BY media_geral DESC
LIMIT 10;
