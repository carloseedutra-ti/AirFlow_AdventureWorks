
WITH vendas_por_subcategoria AS (
    SELECT p.subcategoria, SUM(f.valor_total) AS total_vendas_subcategoria
    FROM fato_vendas f
    JOIN dim_produto p ON p.product_id = f.product_id
    GROUP BY p.subcategoria
),
total_geral AS (
    SELECT SUM(total_vendas_subcategoria) AS total_geral
    FROM vendas_por_subcategoria
)
SELECT v.subcategoria, v.total_vendas_subcategoria,
       CASE WHEN t.total_geral = 0 THEN 0
            ELSE (v.total_vendas_subcategoria / t.total_geral) * 100
       END AS participacao_percentual
FROM vendas_por_subcategoria v
CROSS JOIN total_geral t
ORDER BY v.total_vendas_subcategoria DESC;
