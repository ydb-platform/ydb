SELECT i1.sup_id, COUNT(*) AS cnt
FROM `/Root/items` AS i1
WHERE i1.late = 1
  AND EXISTS (
      SELECT * FROM `/Root/items` AS i2
      WHERE i2.order_id = i1.order_id AND i2.sup_id != i1.sup_id
  )
  AND NOT EXISTS (
      SELECT * FROM `/Root/items` AS i3
      WHERE i3.order_id = i1.order_id AND i3.sup_id != i1.sup_id AND i3.late = 1
  )
GROUP BY i1.sup_id
ORDER BY cnt DESC, i1.sup_id;
