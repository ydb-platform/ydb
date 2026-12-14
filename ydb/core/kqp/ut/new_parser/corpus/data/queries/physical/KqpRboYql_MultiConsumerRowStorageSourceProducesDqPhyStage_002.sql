SELECT s.region_id, s.amount
FROM `/Root/sales` AS s
INNER JOIN `/Root/quotas` AS q
  ON s.region_id = q.region_id AND s.amount > q.threshold
ORDER BY s.region_id;
