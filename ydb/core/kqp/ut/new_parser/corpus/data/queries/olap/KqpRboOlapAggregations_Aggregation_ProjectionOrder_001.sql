--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    resource_id, level, count(*) as c
                FROM `/Root/olapStore/olapTable`
                GROUP BY resource_id, level
                ORDER BY c, resource_id DESC LIMIT 3
