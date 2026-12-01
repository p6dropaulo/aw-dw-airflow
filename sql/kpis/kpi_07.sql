SELECT ca.canal,
       COUNT(DISTINCT f.sales_order_id) AS pedidos,
       ROUND(SUM(f.valor_liquido), 2)   AS receita_liquida,
       ROUND(100 * SUM(f.valor_liquido) / SUM(SUM(f.valor_liquido)) OVER (), 2) AS pct_receita
FROM fato_vendas f
JOIN dim_canal ca ON ca.sk_canal = f.sk_canal
GROUP BY ca.canal
ORDER BY receita_liquida DESC;