--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, MAX(resource_id)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY level
