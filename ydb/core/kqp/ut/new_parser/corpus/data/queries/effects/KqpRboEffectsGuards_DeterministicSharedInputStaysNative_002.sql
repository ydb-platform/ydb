$rows = SELECT 1ul AS k, 42ul AS v;
UPSERT INTO A SELECT k, v FROM $rows;
UPSERT INTO B SELECT k, v FROM $rows;
