PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptShuffleElimination = 'false';

                $grouped = SELECT k, payload, SUM(id) AS total FROM `/Root/aggregation` GROUP BY k, payload;
                $ranked = SELECT k, payload, total, ROW_NUMBER() OVER (PARTITION BY total ORDER BY k) AS rn FROM $grouped;
                SELECT k, payload, SUM(total) AS total, MAX(rn) AS rn FROM $ranked
                GROUP BY k, payload ORDER BY k, payload;
