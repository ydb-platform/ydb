--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";

        PRAGMA Kikimr.OptForceOlapPushdownDistinct = "level";

        PRAGMA Kikimr.OptForceOlapPushdownDistinctLimit = "5";


        SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromMicroseconds(1000000) AND `timestamp` < DateTime::FromMicroseconds(1000030)
LIMIT 5
