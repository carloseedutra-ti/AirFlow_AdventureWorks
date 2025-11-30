
WITH vendas_mensais AS (
    SELECT d.ano, d.mes, TO_CHAR(d.data, 'YYYY-MM') AS ano_mes,
           SUM(f.valor_total) AS total_vendas
    FROM fato_vendas f
    JOIN dim_data d ON d.data = f.data_pedido
    GROUP BY d.ano, d.mes, TO_CHAR(d.data, 'YYYY-MM')
)
SELECT ano, mes, ano_mes, total_vendas,
       LAG(total_vendas) OVER (ORDER BY ano, mes) AS vendas_mes_anterior,
       CASE WHEN LAG(total_vendas) OVER (ORDER BY ano, mes) = 0 THEN NULL
            ELSE (total_vendas - LAG(total_vendas) OVER (ORDER BY ano, mes))
                 / LAG(total_vendas) OVER (ORDER BY ano, mes) * 100
       END AS variacao_percentual
FROM vendas_mensais
ORDER BY ano, mes;
