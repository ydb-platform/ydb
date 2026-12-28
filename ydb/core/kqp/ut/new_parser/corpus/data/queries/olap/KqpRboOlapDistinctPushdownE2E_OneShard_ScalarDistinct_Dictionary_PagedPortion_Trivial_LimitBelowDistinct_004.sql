--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
LIMIT 100
