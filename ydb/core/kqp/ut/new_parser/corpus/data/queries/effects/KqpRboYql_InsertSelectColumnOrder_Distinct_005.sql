INSERT INTO dst (_q_001_f_001_type, _q_001_f_001_rrref, _ydb_pk)
SELECT DISTINCT 
    _q_001_f_001_type, _q_001_f_001_rrref, CAST("target" AS Utf8)
    FROM src;
