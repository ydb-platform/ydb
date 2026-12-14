REPLACE INTO TargetRows (k, a) SELECT k, a FROM SourceRows WHERE k < 0;
