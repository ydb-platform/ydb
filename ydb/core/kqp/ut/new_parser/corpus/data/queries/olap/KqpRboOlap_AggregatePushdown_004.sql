PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(*), SUM(new_column1), AVG(level) AS avg_level, MIN(uid)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY avg_level
