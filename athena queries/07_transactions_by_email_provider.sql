SELECT
    e.PurchaserProvider,
    COUNT(*) AS TotalTransactions
FROM fact_transactions f
JOIN dim_email e
ON f.EmailKey = e.EmailKey
GROUP BY e.PurchaserProvider
ORDER BY TotalTransactions DESC;
