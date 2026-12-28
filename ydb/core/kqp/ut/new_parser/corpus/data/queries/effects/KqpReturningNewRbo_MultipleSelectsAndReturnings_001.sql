SELECT * FROM t3;
UPSERT INTO t1 (key, val) VALUES (10, "x") RETURNING key, val;
SELECT * FROM t3;
UPSERT INTO t2 (key, val) VALUES (20, "y") RETURNING key, val;
SELECT * FROM t3;
