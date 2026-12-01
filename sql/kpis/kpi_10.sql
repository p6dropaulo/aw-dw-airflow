SELECT MAX(p.nome_produto) FILTER (WHERE p.flag_atual) AS nome_produto,
       MAX(p.categoria) FILTER (WHERE p.flag_atual) AS categoria,
       SUM(f.quantidade) AS quantidade_vendida
FROM fato_vendas f
JOIN dim_produto p ON p.sk_produto = f.sk_produto
GROUP BY p.id_produto_origem
ORDER BY quantidade_vendida DESC, nome_produto
LIMIT 10;
