-- Qual é a diferença de nota média entre escola pública e privada em cada UF?
WITH medias AS (
    SELECT sg_uf_esc AS uf, rede,
           sum(soma_nota_geral)
               / sum(qt_validos) AS media
    FROM desempenho_uf_rede
    GROUP BY sg_uf_esc, rede
)
SELECT pri.uf,
       round(pri.media, 1) AS privada,
       round(pub.media, 1) AS publica,
       round(pri.media - pub.media, 1) AS diferenca
FROM medias pri
JOIN medias pub ON pub.uf = pri.uf
               AND pub.rede = 'Pública'
WHERE pri.rede = 'Privada'
ORDER BY pri.media - pub.media DESC;
