--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;
SELECT
    level, COUNT(level)
FROM `/Root/olapStore/olapTable`
GROUP BY level
ORDER BY level
