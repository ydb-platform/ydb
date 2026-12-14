--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT JSON_VALUE(json_payload, "$.\"a.b.c\"") AS jsonDoc FROM `/Root/olapStore/olapTable`
WHERE level = 3 AND `timestamp` >= DateTime::FromMicroseconds(1) AND `timestamp` <= DateTime::FromMicroseconds(50)
LIMIT 100
