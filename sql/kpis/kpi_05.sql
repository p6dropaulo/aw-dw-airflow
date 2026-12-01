SELECT ROUND(SUM(valor_bruto), 2)    AS faturamento_bruto,
       ROUND(SUM(valor_desconto), 2) AS total_descontos,
       ROUND(SUM(valor_liquido), 2)  AS receita_liquida
FROM fato_vendas;