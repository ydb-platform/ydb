PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;
$filter_query = 
                SELECT `a`, `c`, `h`, `k`, `i`,
                    `au`, `o`, `q`,
                    `m`, `ab`, `af`, `aa`
                FROM `/Root/t1`
                WHERE `a` >= CurrentUtcDatetime() - Interval("P1D")
                    AND `af` = "value16"
                    AND `o` = "value08"
                LIMIT 10;

SELECT * FROM $filter_query;
