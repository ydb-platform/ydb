PRAGMA ydb.DqChannelVersion = "1";
PRAGMA OrderedColumns;

                $start_time = CurrentUtcDatetime() - Interval("P1D");
                $end_time = CurrentUtcDatetime();

                SELECT count(*) AS cnt, d, k
                FROM `/Root/t1`
                WHERE a >= $start_time AND a <= $end_time
                    AND c = "value25"
                GROUP BY d, k
                ORDER BY cnt DESC;
