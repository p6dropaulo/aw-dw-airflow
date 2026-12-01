SELECT d.ano,
       t.regiao,
       ROUND(SUM(f.valor_bruto), 2) AS faturamento_bruto
FROM fato_vendas f
JOIN dim_data d       ON d.sk_data = f.sk_data
JOIN dim_territorio t ON t.sk_territorio = f.sk_territorio
GROUP BY d.ano, t.regiao
ORDER BY d.ano, faturamento_bruto DESC;