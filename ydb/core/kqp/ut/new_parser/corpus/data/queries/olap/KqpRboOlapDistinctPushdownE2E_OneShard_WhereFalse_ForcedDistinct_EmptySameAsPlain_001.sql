--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
WHERE 1 = 0
LIMIT 10
