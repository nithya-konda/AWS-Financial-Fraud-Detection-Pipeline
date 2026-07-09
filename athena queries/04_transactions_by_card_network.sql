SELECT
    c.CardNetwork,
    COUNT(*) AS TotalTransactions
FROM fact_transactions f
JOIN dim_card c
ON f.CardKey = c.CardKey
GROUP BY c.CardNetwork
ORDER BY TotalTransactions DESC;
