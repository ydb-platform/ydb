--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "resource_id";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "10";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
ORDER BY resource_id
LIMIT 10
