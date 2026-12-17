PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT SOME(level) AS some_level, COUNT(level)
                FROM `/Root/olapStore/olapTable`
                GROUP BY level
                ORDER BY some_level
