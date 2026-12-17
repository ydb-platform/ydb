SELECT l.id, r.id, s.id FROM t AS l LEFT JOIN t AS r ON CAST(l.a AS Int64) = r.id LEFT JOIN t AS s ON CAST(l.a AS Int64) = s.id;
