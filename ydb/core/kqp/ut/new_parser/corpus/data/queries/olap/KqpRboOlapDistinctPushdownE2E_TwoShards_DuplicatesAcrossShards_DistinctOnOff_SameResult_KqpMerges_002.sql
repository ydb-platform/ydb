--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "resource_id";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "80";


        SELECT DISTINCT resource_id FROM `/Root/olapStore/olapTable`
LIMIT 80
