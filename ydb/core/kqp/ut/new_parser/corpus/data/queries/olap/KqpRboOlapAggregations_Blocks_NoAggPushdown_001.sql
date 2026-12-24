--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                PRAGMA UseBlocks;
                SELECT
                    COUNT(DISTINCT id)
                FROM `/Root/tableWithNulls`;
