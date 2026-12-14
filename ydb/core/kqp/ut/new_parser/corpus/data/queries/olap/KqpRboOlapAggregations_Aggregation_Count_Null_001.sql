--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
