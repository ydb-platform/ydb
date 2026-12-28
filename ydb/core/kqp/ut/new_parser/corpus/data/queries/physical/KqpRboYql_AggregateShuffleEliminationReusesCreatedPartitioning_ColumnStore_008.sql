PRAGMA YqlSelect = 'force';
PRAGMA ydb.OptShuffleElimination = 'false';

                $grouped = SELECT DISTINCT payload, k FROM `/Root/aggregation`;
                SELECT k, payload, COUNT(*) AS n FROM $grouped
                GROUP BY k, payload ORDER BY k, payload;
