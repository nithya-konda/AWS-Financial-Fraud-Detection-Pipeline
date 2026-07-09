SELECT
    d.MonthName,
    ROUND(SUM(f.TransactionAmt),2) AS TotalTransactionAmount
FROM fact_transactions f
JOIN dim_date d
ON f.DateKey = d.DateKey
GROUP BY d.MonthName
ORDER BY TotalTransactionAmount DESC;
