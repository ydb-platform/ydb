PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(*), COUNT(level), SUM(level), AVG(level), MIN(`timestamp`), MAX(uid)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 100
