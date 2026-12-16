INSERT INTO dst (_q_001_f_001_type, _q_001_f_001_rrref, _ydb_pk)
SELECT DISTINCT 
    _q_001_f_001_type, _q_001_f_001_rrref, CAST("limited" AS Utf8)
    FROM src ORDER BY _q_001_f_001_type LIMIT 1;
