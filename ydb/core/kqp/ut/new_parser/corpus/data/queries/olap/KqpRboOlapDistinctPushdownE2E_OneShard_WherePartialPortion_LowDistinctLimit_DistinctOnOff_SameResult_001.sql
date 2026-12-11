--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromMicroseconds(41) AND `timestamp` <= DateTime::FromMicroseconds(50)
LIMIT 10
