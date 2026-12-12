SELECT l.id + (SELECT MAX(r.id) FROM t AS r WHERE r.id = l.id) + (SELECT MAX(s.id) FROM t AS s WHERE s.a = l.a), l.id FROM t AS l;
