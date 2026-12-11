$rows = SELECT 1ul AS k, RandomNumber(1) AS v;
SELECT k, v FROM $rows;
UPSERT INTO A SELECT k, v FROM $rows;
