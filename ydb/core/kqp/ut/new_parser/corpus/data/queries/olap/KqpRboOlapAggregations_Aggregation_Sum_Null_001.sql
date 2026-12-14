--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
