--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT
                    SUM(level), COUNT(*), AVG(level)
                FROM `/Root/tableWithNulls`
