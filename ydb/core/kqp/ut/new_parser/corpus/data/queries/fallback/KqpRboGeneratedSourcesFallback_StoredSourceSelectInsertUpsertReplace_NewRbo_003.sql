INSERT INTO TargetRows (k, a, b)
SELECT k, a, b FROM SourceRows WHERE k = 1;
