SELECT d.key FROM (SELECT key FROM t AS x(key, label, count)) AS d;
