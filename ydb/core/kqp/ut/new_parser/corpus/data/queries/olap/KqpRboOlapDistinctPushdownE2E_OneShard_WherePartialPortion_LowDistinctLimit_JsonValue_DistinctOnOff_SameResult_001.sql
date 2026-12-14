--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptEnableOlapPushdownProjections = "true";
        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "jsonDoc";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";


        SELECT DISTINCT JSON_VALUE(json_payload, "$.\"a.b.c\"") AS jsonDoc FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromMicroseconds(41) AND `timestamp` <= DateTime::FromMicroseconds(50)
LIMIT 10
