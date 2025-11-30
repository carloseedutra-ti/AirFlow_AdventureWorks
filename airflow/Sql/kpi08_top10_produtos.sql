
SELECT p.product_id, p.name AS nome_produto, SUM(f.quantidade) AS quantidade_total
FROM fato_vendas f
JOIN dim_produto p ON p.product_id = f.product_id
GROUP BY p.product_id, p.name
ORDER BY quantidade_total DESC
LIMIT 10;
