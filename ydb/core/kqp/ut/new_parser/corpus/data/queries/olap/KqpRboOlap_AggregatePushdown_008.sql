PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT MAX(level) AS max_level, COUNT(*) AS cnt
                FROM `/Root/olapStore/olapTable`
                WHERE level < 3
                GROUP BY resource_id
                ORDER BY max_level, cnt
                LIMIT 5
