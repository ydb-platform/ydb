PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptShuffleElimination = 'false';

                $grouped = SELECT k, payload, SUM(id) AS total FROM `/Root/aggregation` GROUP BY k, payload;
                $ranked = SELECT k, payload, total, ROW_NUMBER() OVER (PARTITION BY k ORDER BY payload) AS rn FROM $grouped;
                SELECT k, SUM(total) AS total, MAX(rn) AS rn FROM $ranked
                GROUP BY k ORDER BY k;
