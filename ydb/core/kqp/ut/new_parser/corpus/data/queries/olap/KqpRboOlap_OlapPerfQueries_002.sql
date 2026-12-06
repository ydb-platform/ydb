PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `o`, `p`, `q`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND af = "value05"
                    AND `l` = "value12"
                LIMIT 10;

SELECT * FROM $filter_query;
