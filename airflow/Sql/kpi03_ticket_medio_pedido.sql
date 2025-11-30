
SELECT AVG(valor_pedido) AS ticket_medio_por_pedido
FROM (
    SELECT sales_order_id, SUM(valor_total) AS valor_pedido
    FROM fato_vendas
    GROUP BY sales_order_id
) t;
