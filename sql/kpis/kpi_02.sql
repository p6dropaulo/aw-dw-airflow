SELECT MAX(c.nome_cliente) FILTER (WHERE c.flag_atual) AS nome_cliente,
       MAX(c.tipo_cliente) FILTER (WHERE c.flag_atual) AS tipo_cliente,
       COUNT(DISTINCT f.sales_order_id) AS pedidos,
       ROUND(SUM(f.valor_liquido) / COUNT(DISTINCT f.sales_order_id), 2) AS ticket_medio
FROM fato_vendas f
JOIN dim_cliente c ON c.sk_cliente = f.sk_cliente
GROUP BY c.id_cliente_origem
ORDER BY ticket_medio DESC
LIMIT 20;
