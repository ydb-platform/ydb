--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "resource_id";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "100";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
WHERE level = 2
LIMIT 100
