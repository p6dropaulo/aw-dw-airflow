SELECT d.ano,
       d.mes,
       COUNT(DISTINCT f.sales_order_id) AS pedidos
FROM fato_vendas f
JOIN dim_data d ON d.sk_data = f.sk_data
GROUP BY d.ano, d.mes
ORDER BY d.ano, d.mes;