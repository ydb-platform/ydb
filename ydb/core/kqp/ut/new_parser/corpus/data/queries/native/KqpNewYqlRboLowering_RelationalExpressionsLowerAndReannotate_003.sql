SELECT l.id, (SELECT (SELECT MAX(z.id) FROM t AS z WHERE z.id = l.id) FROM t AS r LIMIT 1) FROM t AS l;
