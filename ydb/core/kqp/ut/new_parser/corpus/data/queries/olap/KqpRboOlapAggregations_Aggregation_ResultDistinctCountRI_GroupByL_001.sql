--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, COUNT(DISTINCT resource_id)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
