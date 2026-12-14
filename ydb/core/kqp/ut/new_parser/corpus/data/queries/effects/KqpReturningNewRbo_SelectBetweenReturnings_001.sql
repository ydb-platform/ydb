UPSERT INTO t2 (key, val) VALUES (10, "x") RETURNING key, val;
SELECT key, val FROM t1 ORDER BY key;
UPSERT INTO t3 (key, val) VALUES (20, "y") RETURNING key, val;
