--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    id, SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 4 AND 5
                GROUP BY id
                ORDER BY id;
