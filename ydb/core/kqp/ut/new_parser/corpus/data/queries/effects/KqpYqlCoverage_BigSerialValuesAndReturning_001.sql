PRAGMA ydb.CostBasedOptimizationLevel = '4';
INSERT INTO `/Root/t` (value) VALUES ('first') RETURNING id, value;
