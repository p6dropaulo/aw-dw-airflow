SELECT p.categoria,
       ROUND(100 * SUM(f.valor_desconto) / NULLIF(SUM(f.valor_bruto), 0), 4) AS desconto_medio_pct
FROM fato_vendas f
JOIN dim_produto p ON p.sk_produto = f.sk_produto
GROUP BY p.categoria
ORDER BY desconto_medio_pct DESC;