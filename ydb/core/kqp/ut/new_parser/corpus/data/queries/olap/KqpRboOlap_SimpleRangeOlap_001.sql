--!syntax_v1

SELECT `resource_id`, `timestamp`
FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= CAST(1000000 AS Timestamp)
  AND `timestamp` <= CAST(2000000 AS Timestamp)
