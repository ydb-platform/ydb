PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptShuffleElimination = 'false';

                $grouped = SELECT k, payload, SUM(id) AS total FROM `/Root/aggregation` GROUP BY k, payload;
                SELECT k, payload, SUM(total) AS total, COUNT(*) AS n FROM $grouped
                GROUP BY payload, k ORDER BY k, payload;
