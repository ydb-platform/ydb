SELECT s.region_id, s.amount
FROM `/Root/sales` AS s
WHERE NOT EXISTS (
    SELECT 1 FROM `/Root/quotas` AS q
    WHERE s.region_id = q.region_id AND s.amount > q.threshold
)
ORDER BY s.region_id;
