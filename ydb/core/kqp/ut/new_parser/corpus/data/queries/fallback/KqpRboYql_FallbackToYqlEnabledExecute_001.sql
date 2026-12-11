PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true';
select t1.a from `/Root/t1` as t1;
