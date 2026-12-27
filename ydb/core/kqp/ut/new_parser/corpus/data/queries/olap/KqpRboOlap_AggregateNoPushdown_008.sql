PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(DISTINCT level) FROM `/Root/olapStore/olapTable`
