--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, SOME(id), SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 5 AND 6
                GROUP BY level
                ORDER BY level;
