--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    id, SOME(level)
                FROM `/Root/tableWithNulls`
                WHERE id BETWEEN 6 AND 7
                GROUP BY id
                ORDER BY id;
