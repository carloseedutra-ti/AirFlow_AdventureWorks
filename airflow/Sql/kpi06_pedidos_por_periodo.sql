
-- Pedidos por Dia
SELECT d.data, COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
FROM fato_vendas f
JOIN dim_data d ON d.data = f.data_pedido
GROUP BY d.data
ORDER BY d.data;

-- Pedidos por Mês
SELECT d.ano, d.mes, TO_CHAR(d.data, 'YYYY-MM') AS ano_mes,
       COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
FROM fato_vendas f
JOIN dim_data d ON d.data = f.data_pedido
GROUP BY d.ano, d.mes, TO_CHAR(d.data, 'YYYY-MM')
ORDER BY d.ano, d.mes;

-- Pedidos por Ano
SELECT d.ano, COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
FROM fato_vendas f
JOIN dim_data d ON d.data = f.data_pedido
GROUP BY d.ano
ORDER BY d.ano;
