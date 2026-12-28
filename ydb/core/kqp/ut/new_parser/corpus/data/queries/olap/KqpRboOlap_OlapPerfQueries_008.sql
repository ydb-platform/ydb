PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`,
                    `s`, `t`,
                    `v`, `w`, `y`,
                    `aa`, `aq`, `ar`,
                    `as`, `au`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND c = "value04"
                    AND af = "value05"
                    AND b = "value06"
                    AND `o` = "value07"
                    AND `q` = "value08"
                LIMIT 10;

SELECT * FROM $filter_query;
