PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "false";

                DECLARE $const_0 AS Int64;
                DECLARE $const_1 AS List<String>;
                DECLARE $const_2 AS List<String?>;
                DECLARE $const_3 AS String;
                DECLARE $const_4 AS String;

                SELECT t1._fld8026rref AS __ydb_aggregate_0, MAX(t1._period) AS __ydb_aggregate_1
                FROM `/Root/inforg8025` AS t1
                WHERE t1._period <= $const_0
                    AND t1._fld8027rref IN $const_1
                    AND t1._fld8028rref NOT IN $const_2
                    AND t1._fld543 = $const_3
                    AND t1._fld8026rref = $const_4
                GROUP BY t1._fld8026rref;
