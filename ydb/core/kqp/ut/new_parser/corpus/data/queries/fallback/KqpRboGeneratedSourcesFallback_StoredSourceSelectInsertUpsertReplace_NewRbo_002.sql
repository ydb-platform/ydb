UPSERT INTO TargetRows (k, a)
SELECT k, a FROM SourceRows WHERE k IN (2, 3);
