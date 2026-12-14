--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, COUNT(*), SUM(id)
                FROM `/Root/tableWithNulls`
                WHERE level = 5
                GROUP BY level
                ORDER BY level;
