
SELECT
    SUM(valor_total) AS total_vendas,
    SUM(custo_estimado) AS total_custo_estimado,
    SUM(margem_lucro) AS margem_bruta,
    CASE WHEN SUM(valor_total) = 0 THEN 0
         ELSE (SUM(margem_lucro) / SUM(valor_total)) * 100
    END AS margem_bruta_percentual
FROM fato_vendas;
