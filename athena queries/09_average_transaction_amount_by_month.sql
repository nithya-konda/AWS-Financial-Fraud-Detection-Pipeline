SELECT
    d.MonthName,
    ROUND(AVG(f.TransactionAmt),2) AS AverageTransactionAmount
FROM fact_transactions f
JOIN dim_date d
ON f.DateKey = d.DateKey
GROUP BY d.MonthName
ORDER BY AverageTransactionAmount DESC;
