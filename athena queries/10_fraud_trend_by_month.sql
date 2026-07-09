SELECT
    d.MonthName,
    COUNT(*) AS FraudTransactions
FROM fact_transactions f
JOIN dim_date d
ON f.DateKey = d.DateKey
WHERE f.isFraud = '1'
GROUP BY d.MonthName
ORDER BY FraudTransactions DESC;
