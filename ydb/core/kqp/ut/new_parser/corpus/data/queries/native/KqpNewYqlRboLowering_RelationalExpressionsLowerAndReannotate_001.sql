SELECT COUNT(*) FROM t AS l WHERE EXISTS (SELECT * FROM t AS r WHERE r.id = l.id AND r.a != l.a) AND NOT EXISTS (SELECT * FROM t AS r WHERE r.id = l.id);
