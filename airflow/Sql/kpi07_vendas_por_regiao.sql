
SELECT c.pais, SUM(f.valor_total) AS total_vendas
FROM fato_vendas f
JOIN dim_cliente c ON c.customer_id = f.customer_id
GROUP BY c.pais
ORDER BY total_vendas DESC;
