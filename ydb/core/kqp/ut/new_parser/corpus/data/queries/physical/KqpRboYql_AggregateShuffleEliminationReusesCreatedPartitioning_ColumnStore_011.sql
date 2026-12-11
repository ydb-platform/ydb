PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptShuffleElimination = 'false';

                $grouped = SELECT k, payload, SUM(id) AS total FROM `/Root/aggregation` GROUP BY k, payload;
                SELECT SUM(total) AS total, COUNT(*) AS n FROM $grouped;
