--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    AVG(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 5;
