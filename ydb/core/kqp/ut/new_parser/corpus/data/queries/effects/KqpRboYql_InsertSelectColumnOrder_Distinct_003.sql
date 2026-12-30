INSERT INTO dst (_ydb_pk, _q_001_f_001_type, _q_001_f_001_rrref)
SELECT DISTINCT 
    CAST("aliased" AS Utf8) AS z, _q_001_f_001_type AS y, _q_001_f_001_rrref AS a
    FROM src;
