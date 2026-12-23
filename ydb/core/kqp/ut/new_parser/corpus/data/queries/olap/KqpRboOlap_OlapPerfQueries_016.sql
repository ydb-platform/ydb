PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;

                $input = SELECT
                    a,
                    CAST(`ad` AS String) AS r_a,
                    e,
                    f,
                    COALESCE(CAST(`ad` AS String), "value26") AS isp
                FROM `/Root/t1`
                WHERE a BETWEEN CurrentUtcDatetime() - Interval("P1D") AND CurrentUtcDatetime();

                SELECT * FROM $input
                WHERE isp IN ("value27", "value28", "value29", "value30")
                LIMIT 10;
