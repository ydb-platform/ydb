PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(*) FROM `/Root/olapStore/olapTable`
