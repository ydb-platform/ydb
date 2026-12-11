--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    COUNT(DISTINCT id)
                FROM `/Root/tableWithNulls`
                WHERE level = 5 AND Cast(id AS String) = "5";
