--!syntax_v1

SELECT `resource_id`, `timestamp`
FROM `/Root/olapStore/olapTable`
WHERE `timestamp` <= CAST(1000001 AS Timestamp)
    AND `resource_id` == "1"
