SELECT
    e.PurchaserProvider,
    COUNT(*) AS FraudTransactions
FROM fact_transactions f
JOIN dim_email e
ON f.EmailKey = e.EmailKey
WHERE f.isFraud = '1'
GROUP BY e.PurchaserProvider
ORDER BY FraudTransactions DESC;
