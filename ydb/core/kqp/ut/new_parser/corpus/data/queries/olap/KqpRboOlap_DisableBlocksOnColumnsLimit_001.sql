PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = "true";

                select * from `/Root/t1` as t1 where t1.b > 10 limit 1;
