SELECT l.id, r.value FROM t AS l LEFT JOIN t AS r ON r.id = l.id AND r.a > 1;
