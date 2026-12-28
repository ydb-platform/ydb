INSERT INTO dst (_ydb_pk, _q_001_f_001_type, _q_001_f_001_rrref)
SELECT DISTINCT 
    Unwrap(CAST("union" AS Utf8)) AS _ydb_pk, _q_001_f_001_type, _q_001_f_001_rrref
    FROM src
    UNION
SELECT DISTINCT 
    CAST("union" AS Utf8) AS _ydb_pk, _q_001_f_001_type, _q_001_f_001_rrref
    FROM src ORDER BY _ydb_pk LIMIT 1;
