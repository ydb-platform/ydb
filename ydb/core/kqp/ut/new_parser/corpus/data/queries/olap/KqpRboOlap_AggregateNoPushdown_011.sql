PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                PRAGMA YqlSelectAllowUnnamedGroupByExpr;
                SELECT COUNT(*) AS cnt
                FROM `/Root/olapStore/olapTable`
                GROUP BY level + 1
                ORDER BY cnt
