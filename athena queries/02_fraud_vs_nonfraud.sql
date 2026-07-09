SELECT
    isFraud,
    COUNT(*) AS TotalTransactions
FROM fact_transactions
GROUP BY isFraud
ORDER BY isFraud;
