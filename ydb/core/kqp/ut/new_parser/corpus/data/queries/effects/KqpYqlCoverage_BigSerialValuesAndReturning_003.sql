PRAGMA ydb.CostBasedOptimizationLevel = '4';
INSERT INTO `/Root/t` (value) SELECT value FROM `/Root/t` WHERE id < 0 RETURNING id;
