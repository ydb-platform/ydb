--!syntax_v1

SELECT
    level, message, new_column1, resource_id, timestamp, uid
FROM `/Root/olapStore/olapTable` ORDER BY uid
