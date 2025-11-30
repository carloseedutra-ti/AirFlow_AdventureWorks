
SELECT AVG(valor_cliente) AS ticket_medio_por_cliente
FROM (
    SELECT customer_id, SUM(valor_total) AS valor_cliente
    FROM fato_vendas
    GROUP BY customer_id
) t;
