PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT DISTINCT level FROM `/Root/olapStore/olapTable` ORDER BY level
