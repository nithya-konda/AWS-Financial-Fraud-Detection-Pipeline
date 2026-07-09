SELECT
    d.DeviceCategory,
    COUNT(*) AS TotalTransactions
FROM fact_transactions f
JOIN dim_device d
ON f.DeviceKey = d.DeviceKey
GROUP BY d.DeviceCategory
ORDER BY TotalTransactions DESC;
