SELECT t.regiao,
       COUNT(*)                       AS pedidos,
       ROUND(AVG(x.frete_pedido), 2)  AS frete_medio_por_pedido
FROM (
    SELECT sk_territorio, sales_order_id, SUM(frete_rateado) AS frete_pedido
    FROM fato_vendas
    GROUP BY sk_territorio, sales_order_id
) x
JOIN dim_territorio t ON t.sk_territorio = x.sk_territorio
GROUP BY t.regiao
ORDER BY frete_medio_por_pedido DESC;