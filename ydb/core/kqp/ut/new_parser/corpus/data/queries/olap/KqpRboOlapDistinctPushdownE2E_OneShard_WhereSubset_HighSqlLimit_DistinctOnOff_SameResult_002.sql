--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "resource_id";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "1000";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromMicroseconds(1) AND `timestamp` <= DateTime::FromMicroseconds(10)
LIMIT 1000
