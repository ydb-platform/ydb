PRAGMA ydb.CostBasedOptimizationLevel = '4';
INSERT INTO `/Root/t` (value) VALUES ('second') RETURNING id;
