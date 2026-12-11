PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true";

                SELECT COUNT(*)
                FROM `/Root/olapStore/olapTable`
                WHERE Re2::Match('uid.*')(uid)
