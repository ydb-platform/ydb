PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(level), SUM(level), MIN(level), MAX(level), AVG(level)
                FROM `/Root/olapStore/olapTable`
