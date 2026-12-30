--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, SUM(level)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
