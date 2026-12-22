PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(*), SUM(level), AVG(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level > 1
