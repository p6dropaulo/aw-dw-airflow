SELECT MAX(v.nome_vendedor) FILTER (WHERE v.flag_atual) AS nome_vendedor,
       COUNT(DISTINCT f.sales_order_id)  AS pedidos,
       SUM(f.quantidade)                 AS itens_vendidos,
       ROUND(SUM(f.valor_liquido), 2)    AS receita_liquida
FROM fato_vendas f
JOIN dim_vendedor v ON v.sk_vendedor = f.sk_vendedor
WHERE v.id_vendedor_origem <> 0
GROUP BY v.id_vendedor_origem
ORDER BY receita_liquida DESC;
