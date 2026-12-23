--!syntax_v1

SELECT *
FROM `/Root/olapStore/olapTable`
WHERE `timestamp` < CAST(3000001 AS Timestamp) AND `timestamp` > CAST(3000005 AS Timestamp)
