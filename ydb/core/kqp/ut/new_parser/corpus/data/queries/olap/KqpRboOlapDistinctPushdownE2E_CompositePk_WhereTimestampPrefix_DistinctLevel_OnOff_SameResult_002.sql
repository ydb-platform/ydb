--!syntax_v1
        PRAGMA Kikimr.OptEnableOlapPushdown = "true";


        SELECT DISTINCT `level` FROM `/Root/olapStore/olapTable`
WHERE `timestamp` >= DateTime::FromMicroseconds(1000000) AND `timestamp` < DateTime::FromMicroseconds(1000030)
ORDER BY `level`
LIMIT 3
