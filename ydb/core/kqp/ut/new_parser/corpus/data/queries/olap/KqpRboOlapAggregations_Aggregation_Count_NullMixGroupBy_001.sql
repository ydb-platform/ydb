--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    id, COUNT(level)
                FROM `/Root/tableWithNulls`
                WHERE id > 4 AND id < 7
                GROUP BY id
                ORDER BY id;
