--!syntax_v1
PRAGMA Kikimr.OptUseFinalizeByKey;

                    SELECT
                        COUNT(level + 2)
                    FROM `/Root/olapStore/olapTable`
