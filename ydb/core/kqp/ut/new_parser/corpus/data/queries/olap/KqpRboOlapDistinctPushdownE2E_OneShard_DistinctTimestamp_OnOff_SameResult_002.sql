--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "timestamp";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "50";


        SELECT DISTINCT `timestamp` FROM `/Root/olapStore/olapTable`
LIMIT 50
