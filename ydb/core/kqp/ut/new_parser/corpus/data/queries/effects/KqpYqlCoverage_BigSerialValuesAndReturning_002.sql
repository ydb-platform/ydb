PRAGMA ydb.CostBasedOptimizationLevel = '4';
INSERT INTO `/Root/t` (id, value) VALUES (100, 'explicit') RETURNING id;
