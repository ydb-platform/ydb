PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT SUM(level + 1) FROM `/Root/olapStore/olapTable`
