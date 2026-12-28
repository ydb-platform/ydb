--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/olapStore/olapTable`
                WHERE level = 2
