SELECT p.categoria,
       p.subcategoria,
       SUM(f.quantidade) AS quantidade_vendida
FROM fato_vendas f
JOIN dim_produto p ON p.sk_produto = f.sk_produto
GROUP BY p.categoria, p.subcategoria
ORDER BY p.categoria, quantidade_vendida DESC;