--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT `timestamp` FROM `/Root/olapStore/olapTable`
LIMIT 50
