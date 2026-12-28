--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable`
LIMIT 10
