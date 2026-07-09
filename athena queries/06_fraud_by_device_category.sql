SELECT
    d.DeviceCategory,
    COUNT(*) AS FraudTransactions
FROM fact_transactions f
JOIN dim_device d
ON f.DeviceKey = d.DeviceKey
WHERE f.isFraud = '1'
GROUP BY d.DeviceCategory
ORDER BY FraudTransactions DESC;
