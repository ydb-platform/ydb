--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                SELECT
                    level, COUNT(id), COUNT(level), COUNT(*)
                FROM `/Root/tableWithNulls`
                WHERE id >= 5
                GROUP BY level
                ORDER BY level;
