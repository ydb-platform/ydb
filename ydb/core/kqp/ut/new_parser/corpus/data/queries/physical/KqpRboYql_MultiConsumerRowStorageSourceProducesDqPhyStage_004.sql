SELECT s.region_id, s.amount, q.threshold, q.region_id AS quota_region
FROM `/Root/sales` AS s
LEFT JOIN `/Root/quotas` AS q
  ON s.region_id = q.region_id AND s.amount > q.threshold
ORDER BY s.region_id;
